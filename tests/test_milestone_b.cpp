#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <fcntl.h>
#include <filesystem>
#include <iostream>
#include <string>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "kv_store.hpp"
#include "wal.hpp"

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

struct TempDir {
    std::filesystem::path path;

    explicit TempDir(const std::string& prefix) {
        path = std::filesystem::temp_directory_path() /
               (prefix + "_" + std::to_string(::getpid()) + "_" +
                std::to_string(counter.fetch_add(1, std::memory_order_relaxed)));
        std::filesystem::remove_all(path);
        std::filesystem::create_directories(path);
    }

    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }

    static inline std::atomic<int> counter{0};
};

void test_wal_crc32_and_roundtrip() {
    CHECK(kv::WAL::crc32("123456789") == 0xCBF43926u);

    TempDir dir("kv_wal_roundtrip");
    const std::filesystem::path wal_path = dir.path / "wal.log";

    {
        kv::WAL wal(wal_path, /*fsync_enabled=*/true);
        kv::KVStore store(&wal);
        CHECK(store.recover_from_wal().records_replayed == 0);

        store.set("k1", "v1");
        store.set("k1", "v2");
        store.set("k2", "hello world");
        store.set("empty", "");
        store.set("k3", "to_delete");
        CHECK(store.del("k3"));
        CHECK(!store.del("missing_key"));
    }

    {
        kv::WAL wal(wal_path, /*fsync_enabled=*/true);
        kv::KVStore recovered(&wal);
        const kv::WAL::ReplayStats stats = recovered.recover_from_wal();
        CHECK(stats.records_replayed == 6);
        CHECK(stats.truncated_tail_bytes == 0);
        CHECK(recovered.get("k1") == "v2");
        CHECK(recovered.get("k2") == "hello world");
        CHECK(recovered.get("empty") == "");
        CHECK(!recovered.get("k3").has_value());
        CHECK(recovered.size() == 3);
    }
}

void test_wal_truncated_tail_and_crc_corruption() {
    TempDir dir("kv_wal_truncate");
    const std::filesystem::path wal_path = dir.path / "wal.log";

    std::size_t valid_size = 0;
    {
        kv::WAL wal(wal_path, /*fsync_enabled=*/false);
        kv::KVStore store(&wal);
        for (int i = 0; i < 5; ++i) {
            store.set("k" + std::to_string(i), "val_" + std::to_string(i));
        }
        valid_size = wal.file_size_bytes();
        CHECK(valid_size > 0);
    }

    // Append 5 partial header/payload bytes simulating a mid-write crash.
    {
        const int fd = ::open(wal_path.c_str(), O_WRONLY | O_APPEND);
        CHECK(fd >= 0);
        const std::uint8_t partial[5]{0x0A, 0x00, 0x00, 0x00, 0xDE};
        CHECK(::write(fd, partial, sizeof(partial)) == sizeof(partial));
        ::close(fd);
    }

    // Replay must recover all 5 records, truncate the 5-byte tail, and allow subsequent writes.
    {
        kv::WAL wal(wal_path, /*fsync_enabled=*/true);
        kv::KVStore store(&wal);
        const kv::WAL::ReplayStats stats = store.recover_from_wal();
        CHECK(stats.records_replayed == 5);
        CHECK(stats.truncated_tail_bytes == 5);
        CHECK(stats.valid_bytes == valid_size);
        CHECK(wal.file_size_bytes() == valid_size);
        CHECK(std::filesystem::file_size(wal_path) == valid_size);

        for (int i = 5; i < 8; ++i) {
            store.set("k" + std::to_string(i), "val_" + std::to_string(i));
        }
    }

    // Corrupt the last byte of the 8th record (CRC mismatch on tail record).
    {
        const std::uintmax_t sz = std::filesystem::file_size(wal_path);
        const int fd = ::open(wal_path.c_str(), O_RDWR);
        CHECK(fd >= 0);
        std::uint8_t last_byte = 0;
        CHECK(::pread(fd, &last_byte, 1, static_cast<off_t>(sz - 1)) == 1);
        last_byte ^= 0xFFu;
        CHECK(::pwrite(fd, &last_byte, 1, static_cast<off_t>(sz - 1)) == 1);
        ::close(fd);
    }

    {
        kv::WAL wal(wal_path, /*fsync_enabled=*/true);
        kv::KVStore store(&wal);
        const kv::WAL::ReplayStats stats = store.recover_from_wal();
        CHECK(stats.records_replayed == 7);
        CHECK(stats.truncated_tail_bytes > 0);
        CHECK(!store.get("k7").has_value());
        store.set("k8", "val_8");
    }

    {
        kv::WAL wal(wal_path, /*fsync_enabled=*/false);
        kv::KVStore store(&wal);
        const kv::WAL::ReplayStats stats = store.recover_from_wal();
        CHECK(stats.records_replayed == 8);
        CHECK(stats.truncated_tail_bytes == 0);
        CHECK(store.get("k0") == "val_0");
        CHECK(store.get("k6") == "val_6");
        CHECK(!store.get("k7").has_value());
        CHECK(store.get("k8") == "val_8");
    }
}

void test_wal_concurrent_strict_write_ordering() {
    TempDir dir("kv_wal_order");
    const std::filesystem::path wal_path = dir.path / "wal.log";

    std::vector<std::pair<std::string, std::string>> expected_dump;
    {
        kv::WAL wal(wal_path, /*fsync_enabled=*/false);
        kv::KVStore store(&wal);

        std::atomic<bool> start{false};
        constexpr int kThreads = 8;
        constexpr int kOps = 150;
        std::vector<std::thread> workers;

        for (int t = 0; t < kThreads; ++t) {
            workers.emplace_back([&, t]() {
                while (!start.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                for (int i = 0; i < kOps; ++i) {
                    const std::string shared = "shared_" + std::to_string((t + i) % 4);
                    if (i % 3 == 0) {
                        store.del(shared);
                    } else {
                        store.set(shared, "t" + std::to_string(t) + "_i" + std::to_string(i));
                    }
                    const std::string priv = "priv_" + std::to_string(t) + "_" + std::to_string(i % 8);
                    store.set(priv, "v" + std::to_string(i));
                }
            });
        }

        start.store(true, std::memory_order_release);
        for (auto& w : workers) {
            w.join();
        }

        expected_dump = store.dump();
        wal.close();
    }

    {
        kv::WAL wal(wal_path, /*fsync_enabled=*/false);
        kv::KVStore replayed(&wal);
        const kv::WAL::ReplayStats stats = replayed.recover_from_wal();
        CHECK(stats.truncated_tail_bytes == 0);
        CHECK(replayed.dump() == expected_dump);
    }
}

}  // namespace

int main() {
    test_wal_crc32_and_roundtrip();
    test_wal_truncated_tail_and_crc_corruption();
    test_wal_concurrent_strict_write_ordering();
    std::cout << "All Milestone B C++ WAL unit & ordering tests passed!" << std::endl;
    return 0;
}
