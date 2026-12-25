#include <atomic>
#include <cstdint>
#include <future>
#include <iostream>
#include <sstream>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "kv_store.hpp"
#include "net.hpp"
#include "server.hpp"
#include "thread_pool.hpp"

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            const std::string msg = std::string("CHECK FAILED at ") + __FILE__ + \
                                    ":" + std::to_string(__LINE__) + ": " +      \
                                    #cond + "\n";                                \
            std::cerr << msg << std::flush;                                      \
            std::exit(1);                                                        \
        }                                                                        \
    } while (0)

namespace {

void test_thread_pool_bounded_and_drain() {
    kv::ThreadPool pool(2, 3);
    CHECK(pool.worker_count() == 2);
    CHECK(pool.max_queue_size() == 3);

    std::promise<void> gate;
    std::shared_future<void> gate_future = gate.get_future().share();
    std::atomic<int> active{0};
    std::atomic<int> completed{0};

    // Saturate both worker threads and block them on gate_future.
    for (int i = 0; i < 2; ++i) {
        CHECK(pool.try_enqueue([&]() {
            active.fetch_add(1, std::memory_order_relaxed);
            gate_future.wait();
            completed.fetch_add(1, std::memory_order_relaxed);
        }));
    }
    while (active.load(std::memory_order_relaxed) < 2) {
        std::this_thread::yield();
    }

    // Queue has capacity 3; 4th queued task must be rejected immediately.
    for (int i = 0; i < 3; ++i) {
        CHECK(pool.try_enqueue([&]() {
            completed.fetch_add(1, std::memory_order_relaxed);
        }));
    }
    CHECK(pool.queue_size() == 3);
    CHECK(!pool.try_enqueue([&]() {
        completed.fetch_add(1, std::memory_order_relaxed);
    }));

    gate.set_value();
    pool.shutdown();

    CHECK(completed.load(std::memory_order_relaxed) == 5);
    CHECK(pool.is_stopping());
    CHECK(!pool.try_enqueue([]() {}));
    CHECK(!pool.enqueue([]() {}));
}

void test_thread_pool_blocking_enqueue() {
    kv::ThreadPool pool(2, 2);
    std::atomic<int> count{0};

    std::vector<std::thread> producers;
    for (int p = 0; p < 4; ++p) {
        producers.emplace_back([&]() {
            for (int i = 0; i < 50; ++i) {
                CHECK(pool.enqueue([&]() {
                    count.fetch_add(1, std::memory_order_relaxed);
                }));
            }
        });
    }
    for (auto& t : producers) {
        t.join();
    }

    pool.shutdown();
    CHECK(count.load(std::memory_order_relaxed) == 200);
}

void test_kv_store_concurrent_shared_mutex() {
    kv::KVStore store;
    for (int h = 0; h < 8; ++h) {
        store.set("hot_" + std::to_string(h), "init");
    }

    std::atomic<bool> start{false};
    constexpr int kWriters = 8;
    constexpr int kReaders = 16;
    constexpr int kIters = 400;

    std::vector<std::thread> threads;
    for (int w = 0; w < kWriters; ++w) {
        threads.emplace_back([&, w]() {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int i = 0; i < kIters; ++i) {
                const std::string priv_key = "priv_" + std::to_string(w) + "_" + std::to_string(i % 16);
                const std::string priv_val = "v_" + std::to_string(w) + "_" + std::to_string(i);
                store.set(priv_key, priv_val);
                CHECK(store.get(priv_key) == priv_val);

                const std::string hot_key = "hot_" + std::to_string((w + i) % 8);
                store.set(hot_key, "writer_" + std::to_string(w));

                const std::string temp_key = "tmp_" + std::to_string(w);
                store.set(temp_key, "ephemeral");
                CHECK(store.del(temp_key));
                CHECK(!store.del(temp_key));
            }
        });
    }

    for (int r = 0; r < kReaders; ++r) {
        threads.emplace_back([&, r]() {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int i = 0; i < kIters; ++i) {
                const std::string hot_key = "hot_" + std::to_string((r + i) % 8);
                auto val = store.get(hot_key);
                CHECK(val.has_value());
                CHECK(*val == "init" || val->rfind("writer_", 0) == 0);
                if (i % 50 == 0) {
                    auto snapshot = store.dump();
                    CHECK(snapshot.size() >= 8);
                    auto s = store.stats();
                    CHECK(s.gets == s.hits + s.misses);
                }
            }
        });
    }

    start.store(true, std::memory_order_release);
    for (auto& t : threads) {
        t.join();
    }

    const kv::KVStore::Stats stats = store.stats();
    CHECK(stats.gets == stats.hits + stats.misses);
    CHECK(stats.sets == static_cast<std::uint64_t>(8 + kWriters * kIters * 3));
    CHECK(stats.dels == static_cast<std::uint64_t>(kWriters * kIters * 2));
    CHECK(stats.keys == static_cast<std::size_t>(8 + kWriters * 16));
}

std::string read_line_blocking(int fd, std::string& buf) {
    while (true) {
        const std::size_t nl = buf.find('\n');
        if (nl != std::string::npos) {
            std::string line = buf.substr(0, nl);
            buf.erase(0, nl + 1);
            if (!line.empty() && line.back() == '\r') {
                line.pop_back();
            }
            return line;
        }
        char tmp[1024];
        const ssize_t n = ::recv(fd, tmp, sizeof(tmp), 0);
        CHECK(n > 0);
        buf.append(tmp, static_cast<std::size_t>(n));
    }
}

void test_server_concurrent_and_pipelined() {
    kv::KVStore store;
    kv::KVServer::Config cfg;
    cfg.host = "127.0.0.1";
    cfg.port = 0;
    cfg.num_workers = 4;
    cfg.max_queue_size = 256;

    kv::KVServer server(store, cfg);
    const std::uint16_t port = server.bound_port();
    CHECK(port > 0);

    std::thread server_thread([&]() { server.run(); });

    constexpr int kClients = 8;
    std::vector<std::thread> clients;
    for (int c = 0; c < kClients; ++c) {
        clients.emplace_back([&, c]() {
            const int fd = kv::net::connect_tcp("127.0.0.1", port);
            CHECK(fd >= 0);
            std::string buf;

            CHECK(kv::net::send_all(fd, "PING\n"));
            CHECK(read_line_blocking(fd, buf) == "PONG");

            const std::string key = "client_" + std::to_string(c);
            const std::string pipelined =
                "SET " + key + " hello world\n"
                "GET " + key + "\n"
                "EXISTS " + key + "\n"
                "DEL " + key + "\n"
                "GET " + key + "\n"
                "QUIT\n";
            CHECK(kv::net::send_all(fd, pipelined));

            CHECK(read_line_blocking(fd, buf) == "OK");
            CHECK(read_line_blocking(fd, buf) == "VALUE hello world");
            CHECK(read_line_blocking(fd, buf) == "1");
            CHECK(read_line_blocking(fd, buf) == "DELETED");
            CHECK(read_line_blocking(fd, buf) == "NOT_FOUND");
            CHECK(read_line_blocking(fd, buf) == "BYE");

            ::close(fd);
        });
    }

    for (auto& t : clients) {
        t.join();
    }

    server.request_stop();
    server_thread.join();

    const kv::KVStore::Stats stats = store.stats();
    CHECK(stats.keys == 0);
    CHECK(stats.sets == kClients);
    CHECK(stats.gets == kClients * 2);
    CHECK(stats.hits == kClients);
    CHECK(stats.misses == kClients);
}

}  // namespace

int main() {
    test_thread_pool_bounded_and_drain();
    test_thread_pool_blocking_enqueue();
    test_kv_store_concurrent_shared_mutex();
    test_server_concurrent_and_pipelined();
    std::cout << "All Milestone A C++ unit & concurrency tests passed!" << std::endl;
    return 0;
}
