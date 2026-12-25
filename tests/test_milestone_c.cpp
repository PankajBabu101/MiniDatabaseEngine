#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <vector>

#include "coordinator.hpp"
#include "hash_ring.hpp"
#include "kv_store.hpp"
#include "net.hpp"
#include "server.hpp"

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

std::string send_cmd(int fd, std::string& buf, const std::string& line) {
    CHECK(kv::net::send_all(fd, line + "\n"));
    std::string reply;
    CHECK(kv::net::recv_line(fd, buf, reply));
    return reply;
}

void test_hash_ring_distribution_and_remapping() {
    kv::HashRing ring3(100);
    CHECK(ring3.add_node("node1"));
    CHECK(ring3.add_node("node2"));
    CHECK(ring3.add_node("node3"));
    CHECK(ring3.node_count() == 3);
    CHECK(ring3.vnode_count() == 300);

    constexpr std::size_t kNumKeys = 10000;
    std::unordered_map<std::string, std::size_t> primary_counts;
    std::vector<std::string> primary_before(kNumKeys);

    for (std::size_t i = 0; i < kNumKeys; ++i) {
        const std::string key = "key_" + std::to_string(i);
        const auto reps = ring3.get_nodes(key, 2);
        CHECK(reps.size() == 2);
        CHECK(reps[0] != reps[1]);
        primary_before[i] = reps[0];
        primary_counts[reps[0]]++;
    }

    std::cout << "HashRing(100 vnodes, N=3, 10k keys) primary distribution:";
    for (const char* id : {"node1", "node2", "node3"}) {
        const double pct = 100.0 * static_cast<double>(primary_counts[id]) / kNumKeys;
        std::cout << " " << id << "=" << std::fixed << std::setprecision(2) << pct << "%";
        CHECK(pct >= 24.0 && pct <= 44.0);
    }
    std::cout << std::endl;

    kv::HashRing ring4 = ring3;
    CHECK(ring4.add_node("node4"));
    CHECK(ring4.vnode_count() == 400);

    std::size_t ring_remapped_join = 0;
    std::size_t mod_remapped_join = 0;
    for (std::size_t i = 0; i < kNumKeys; ++i) {
        const std::string key = "key_" + std::to_string(i);
        const std::string after = ring4.primary_node(key);
        if (after != primary_before[i]) {
            ++ring_remapped_join;
        }
        const std::uint64_t h = kv::HashRing::fnv1a_64(key);
        if ((h % 3) != (h % 4)) {
            ++mod_remapped_join;
        }
    }

    const double ring_join_pct = 100.0 * static_cast<double>(ring_remapped_join) / kNumKeys;
    const double mod_join_pct = 100.0 * static_cast<double>(mod_remapped_join) / kNumKeys;
    std::cout << std::fixed << std::setprecision(2)
              << "Scale N=3->4 primary remapping: HashRing=" << ring_join_pct
              << "% vs hash(key)%N=" << mod_join_pct << "%" << std::endl;
    CHECK(ring_join_pct < 35.0);
    CHECK(mod_join_pct > 65.0);

    kv::HashRing ring3_after_leave = ring4;
    CHECK(ring3_after_leave.remove_node("node2"));
    std::size_t ring_remapped_leave = 0;
    std::size_t mod_remapped_leave = 0;
    for (std::size_t i = 0; i < kNumKeys; ++i) {
        const std::string key = "key_" + std::to_string(i);
        if (ring3_after_leave.primary_node(key) != ring4.primary_node(key)) {
            ++ring_remapped_leave;
        }
        const std::uint64_t h = kv::HashRing::fnv1a_64(key);
        if ((h % 4) != (h % 3)) {
            ++mod_remapped_leave;
        }
    }
    const double ring_leave_pct = 100.0 * static_cast<double>(ring_remapped_leave) / kNumKeys;
    const double mod_leave_pct = 100.0 * static_cast<double>(mod_remapped_leave) / kNumKeys;
    std::cout << std::fixed << std::setprecision(2)
              << "Scale N=4->3 primary remapping: HashRing=" << ring_leave_pct
              << "% vs hash(key)%N=" << mod_leave_pct << "%" << std::endl;
    CHECK(ring_leave_pct < 35.0);
    CHECK(mod_leave_pct > 65.0);
}

void test_node_repl_and_dump_commands() {
    kv::KVStore store;
    kv::KVServer server(store, {"127.0.0.1", 0, 2, 64});
    const std::uint16_t port = server.bound_port();
    std::thread t([&]() { server.run(); });

    const int fd = kv::net::connect_tcp("127.0.0.1", port);
    CHECK(fd >= 0);
    std::string buf;

    CHECK(send_cmd(fd, buf, "REPL_SET alpha one two") == "OK");
    CHECK(send_cmd(fd, buf, "REPL_SET beta three") == "OK");
    CHECK(send_cmd(fd, buf, "REPL_DEL beta") == "DELETED");
    CHECK(send_cmd(fd, buf, "REPL_DEL beta") == "NOT_FOUND");

    CHECK(kv::net::send_all(fd, "DUMP\n"));
    std::string line;
    CHECK(kv::net::recv_line(fd, buf, line) && line == "BEGIN_DUMP 1");
    CHECK(kv::net::recv_line(fd, buf, line) && line == "ENTRY alpha one two");
    CHECK(kv::net::recv_line(fd, buf, line) && line == "END_DUMP");

    CHECK(send_cmd(fd, buf, "QUIT") == "BYE");
    ::close(fd);

    server.request_stop();
    t.join();
}

struct NodeInstance {
    kv::KVStore store;
    std::unique_ptr<kv::KVServer> server;
    std::thread thread;
    std::uint16_t port = 0;

    void start() {
        server = std::make_unique<kv::KVServer>(store, kv::KVServer::Config{"127.0.0.1", 0, 4, 256});
        port = server->bound_port();
        thread = std::thread([this]() { server->run(); });
    }

    void stop() {
        if (server) {
            server->request_stop();
        }
        if (thread.joinable()) {
            thread.join();
        }
        server.reset();
    }
};

void test_coordinator_replication_failover_and_admin() {
    NodeInstance n1, n2, n3, n4;
    n1.start();
    n2.start();
    n3.start();
    n4.start();
    const std::uint16_t orig_n1_port = n1.port;

    std::vector<std::pair<std::string, kv::NodeEndpoint>> initial = {
        {"node1", {"127.0.0.1", n1.port}},
        {"node2", {"127.0.0.1", n2.port}},
        {"node3", {"127.0.0.1", n3.port}},
    };

    kv::ClusterCoordinator coord(initial, {2, 100, 1500});
    kv::KVServer coord_srv(
        [&coord](std::string_view line) { return coord.handle_line(line); },
        kv::KVServer::Config{"127.0.0.1", 0, 8, 256});
    const std::uint16_t cport = coord_srv.bound_port();
    std::thread cthread([&]() { coord_srv.run(); });

    const int fd = kv::net::connect_tcp("127.0.0.1", cport);
    CHECK(fd >= 0);
    std::string buf;

    CHECK(send_cmd(fd, buf, "PING") == "PONG");
    for (int i = 0; i < 60; ++i) {
        CHECK(send_cmd(fd, buf, "SET item_" + std::to_string(i) + " val_" + std::to_string(i)) == "OK");
    }
    CHECK(n1.store.size() + n2.store.size() + n3.store.size() == 120);

    // Concurrent reads/writes across 8 threads
    std::vector<std::thread> clients;
    for (int c = 0; c < 8; ++c) {
        clients.emplace_back([&, c]() {
            const int cfd = kv::net::connect_tcp("127.0.0.1", cport);
            CHECK(cfd >= 0);
            std::string cbuf;
            for (int i = 0; i < 30; ++i) {
                const std::string k = "conc_" + std::to_string(c) + "_" + std::to_string(i);
                CHECK(send_cmd(cfd, cbuf, "SET " + k + " v" + std::to_string(i)) == "OK");
                CHECK(send_cmd(cfd, cbuf, "GET " + k) == "VALUE v" + std::to_string(i));
            }
            CHECK(send_cmd(cfd, cbuf, "QUIT") == "BYE");
            ::close(cfd);
        });
    }
    for (auto& t : clients) {
        t.join();
    }

    // Stop node1, verify read failover + degraded writes, then restart empty node1 and ADMIN_RECOVER
    n1.stop();
    for (int i = 0; i < 60; ++i) {
        CHECK(send_cmd(fd, buf, "GET item_" + std::to_string(i)) == "VALUE val_" + std::to_string(i));
    }
    CHECK(send_cmd(fd, buf, "SET item_0 updated_while_down") == "OK");
    CHECK(send_cmd(fd, buf, "SET item_new_down fresh_val") == "OK");
    CHECK(send_cmd(fd, buf, "DEL item_59") == "DELETED");

    n1.store.clear();
    n1.server = std::make_unique<kv::KVServer>(
        n1.store, kv::KVServer::Config{"127.0.0.1", orig_n1_port, 4, 256});
    n1.thread = std::thread([&]() { n1.server->run(); });

    const std::string rec_resp = send_cmd(fd, buf, "ADMIN_RECOVER node1");
    CHECK(rec_resp.rfind("OK recovered node1 ", 0) == 0);

    // Join node4 and verify migration, then leave node4
    const std::string join_resp =
        send_cmd(fd, buf, "ADMIN_JOIN node4 127.0.0.1:" + std::to_string(n4.port));
    CHECK(join_resp.rfind("OK joined node4 ", 0) == 0);
    CHECK(n4.store.size() > 0);
    const std::size_t total_after_join =
        n1.store.size() + n2.store.size() + n3.store.size() + n4.store.size();
    CHECK(total_after_join == 2 * (60 + 8 * 30));  // item_59 deleted, item_new_down added -> 60 + 240 = 300

    const std::string leave_resp = send_cmd(fd, buf, "ADMIN_LEAVE node4");
    CHECK(leave_resp.rfind("OK left node4 ", 0) == 0);
    CHECK(n1.store.size() + n2.store.size() + n3.store.size() == 2 * 300);

    CHECK(send_cmd(fd, buf, "GET item_0") == "VALUE updated_while_down");
    CHECK(send_cmd(fd, buf, "GET item_new_down") == "VALUE fresh_val");
    CHECK(send_cmd(fd, buf, "GET item_59") == "NOT_FOUND");
    CHECK(send_cmd(fd, buf, "QUIT") == "BYE");
    ::close(fd);

    coord_srv.request_stop();
    cthread.join();
    n1.stop();
    n2.stop();
    n3.stop();
    n4.stop();
}

}  // namespace

int main() {
    test_hash_ring_distribution_and_remapping();
    test_node_repl_and_dump_commands();
    test_coordinator_replication_failover_and_admin();
    std::cout << "All Milestone C C++ HashRing & Coordinator tests passed!" << std::endl;
    return 0;
}
