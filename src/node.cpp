#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <unistd.h>

#include "kv_store.hpp"
#include "net.hpp"
#include "server.hpp"
#include "wal.hpp"

namespace {

int g_sig_write_fd = -1;

void signal_handler(int /*signum*/) {
    if (g_sig_write_fd >= 0) {
        const char byte = 1;
        const ssize_t ignored = ::write(g_sig_write_fd, &byte, 1);
        (void)ignored;
    }
}

void print_usage(const char* prog) {
    std::cerr << "Usage: " << prog
              << " [--host <ip>] [--port <port>] [--threads <n>] [--queue-size <n>]"
              << " [--wal-dir <dir>] [--no-fsync]\n";
}

bool parse_size_arg(const char* arg, std::size_t& out) {
    char* end = nullptr;
    errno = 0;
    const unsigned long long val = std::strtoull(arg, &end, 10);
    if (errno != 0 || end == arg || *end != '\0' || val == 0) {
        return false;
    }
    out = static_cast<std::size_t>(val);
    return true;
}

bool parse_port_arg(const char* arg, std::uint16_t& out) {
    char* end = nullptr;
    errno = 0;
    const unsigned long val = std::strtoul(arg, &end, 10);
    if (errno != 0 || end == arg || *end != '\0' || val > 65535) {
        return false;
    }
    out = static_cast<std::uint16_t>(val);
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    kv::KVServer::Config cfg;
    std::string wal_dir;
    bool no_fsync = false;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto need_value = [&](const std::string& flag) -> const char* {
            if (i + 1 >= argc) {
                std::cerr << "Missing value for " << flag << "\n";
                return nullptr;
            }
            return argv[++i];
        };

        if (arg == "--host") {
            const char* val = need_value(arg);
            if (!val) return 1;
            cfg.host = val;
        } else if (arg == "--port") {
            const char* val = need_value(arg);
            if (!val || !parse_port_arg(val, cfg.port)) {
                std::cerr << "Invalid --port\n";
                return 1;
            }
        } else if (arg == "--threads") {
            const char* val = need_value(arg);
            if (!val || !parse_size_arg(val, cfg.num_workers)) {
                std::cerr << "Invalid --threads\n";
                return 1;
            }
        } else if (arg == "--queue-size") {
            const char* val = need_value(arg);
            if (!val || !parse_size_arg(val, cfg.max_queue_size)) {
                std::cerr << "Invalid --queue-size\n";
                return 1;
            }
        } else if (arg == "--wal-dir") {
            const char* val = need_value(arg);
            if (!val || *val == '\0') {
                std::cerr << "Invalid --wal-dir\n";
                return 1;
            }
            wal_dir = val;
        } else if (arg == "--no-fsync") {
            no_fsync = true;
        } else if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            return 0;
        } else {
            std::cerr << "Unknown argument: " << arg << "\n";
            print_usage(argv[0]);
            return 1;
        }
    }

    std::signal(SIGPIPE, SIG_IGN);

    int sig_pipe[2]{-1, -1};
    if (!kv::net::create_pipe_nonblocking(sig_pipe)) {
        std::cerr << "Failed to initialize signal pipe\n";
        return 1;
    }
    g_sig_write_fd = sig_pipe[1];

    struct sigaction sa{};
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;
    ::sigaction(SIGINT, &sa, nullptr);
    ::sigaction(SIGTERM, &sa, nullptr);

    try {
        std::unique_ptr<kv::WAL> wal;
        if (!wal_dir.empty()) {
            const std::filesystem::path wal_path = std::filesystem::path(wal_dir) / "wal.log";
            wal = std::make_unique<kv::WAL>(wal_path, !no_fsync);
        }

        kv::KVStore store(wal.get());
        if (wal) {
            const kv::WAL::ReplayStats replay = store.recover_from_wal();
            std::cout << "WAL initialized at " << wal->path().string()
                      << " (fsync=" << (wal->fsync_enabled() ? "on" : "off")
                      << ", replayed=" << replay.records_replayed
                      << ", bytes=" << replay.valid_bytes
                      << ", truncated_tail_bytes=" << replay.truncated_tail_bytes << ")"
                      << std::endl;
        }

        kv::KVServer server(store, cfg);
        std::cout << "kv_node listening on " << cfg.host << ":" << server.bound_port()
                  << " (threads=" << cfg.num_workers
                  << ", queue_size=" << cfg.max_queue_size << ")" << std::endl;
        server.run(sig_pipe[0]);
        if (wal) {
            wal->close();
        }
        std::cout << "kv_node shutdown complete" << std::endl;
    } catch (const std::exception& ex) {
        std::cerr << "Fatal error: " << ex.what() << "\n";
        ::close(sig_pipe[0]);
        ::close(sig_pipe[1]);
        return 1;
    }

    ::close(sig_pipe[0]);
    ::close(sig_pipe[1]);
    return 0;
}
