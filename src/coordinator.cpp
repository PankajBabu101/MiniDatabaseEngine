#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <sstream>
#include <string>
#include <unistd.h>
#include <utility>
#include <vector>

#include "coordinator.hpp"
#include "net.hpp"
#include "server.hpp"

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
              << " [--rf <n>] [--vnodes <n>] [--state-path <file>]"
              << " [--node <id>=<host>:<port>]...\n";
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

bool parse_node_spec(const std::string& spec,
                     std::pair<std::string, kv::NodeEndpoint>& out) {
    const std::size_t eq = spec.find('=');
    if (eq == std::string::npos || eq == 0 || eq + 1 >= spec.size()) {
        return false;
    }
    out.first = spec.substr(0, eq);
    return kv::protocol::is_valid_key(out.first) &&
           kv::parse_endpoint(spec.substr(eq + 1), out.second);
}

}  // namespace

int main(int argc, char** argv) {
    kv::KVServer::Config srv_cfg;
    srv_cfg.port = 9000;
    srv_cfg.num_workers = 16;

    kv::ClusterCoordinator::Config coord_cfg;
    std::vector<std::pair<std::string, kv::NodeEndpoint>> initial_nodes;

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
            srv_cfg.host = val;
        } else if (arg == "--port") {
            const char* val = need_value(arg);
            if (!val || !parse_port_arg(val, srv_cfg.port)) {
                std::cerr << "Invalid --port\n";
                return 1;
            }
        } else if (arg == "--threads") {
            const char* val = need_value(arg);
            if (!val || !parse_size_arg(val, srv_cfg.num_workers)) {
                std::cerr << "Invalid --threads\n";
                return 1;
            }
        } else if (arg == "--queue-size") {
            const char* val = need_value(arg);
            if (!val || !parse_size_arg(val, srv_cfg.max_queue_size)) {
                std::cerr << "Invalid --queue-size\n";
                return 1;
            }
        } else if (arg == "--rf") {
            const char* val = need_value(arg);
            if (!val || !parse_size_arg(val, coord_cfg.replication_factor)) {
                std::cerr << "Invalid --rf\n";
                return 1;
            }
        } else if (arg == "--vnodes") {
            const char* val = need_value(arg);
            if (!val || !parse_size_arg(val, coord_cfg.vnodes_per_node)) {
                std::cerr << "Invalid --vnodes\n";
                return 1;
            }
        } else if (arg == "--state-path") {
            const char* val = need_value(arg);
            if (!val || *val == '\0') {
                std::cerr << "Invalid --state-path\n";
                return 1;
            }
            coord_cfg.state_path = val;
        } else if (arg == "--node") {
            const char* val = need_value(arg);
            std::pair<std::string, kv::NodeEndpoint> entry;
            if (!val || !parse_node_spec(val, entry)) {
                std::cerr << "Invalid --node spec (expected <id>=<host>:<port>)\n";
                return 1;
            }
            initial_nodes.push_back(std::move(entry));
        } else if (arg == "--nodes") {
            const char* val = need_value(arg);
            if (!val) return 1;
            std::stringstream ss(val);
            std::string item;
            while (std::getline(ss, item, ',')) {
                if (item.empty()) continue;
                std::pair<std::string, kv::NodeEndpoint> entry;
                if (!parse_node_spec(item, entry)) {
                    std::cerr << "Invalid item in --nodes: " << item << "\n";
                    return 1;
                }
                initial_nodes.push_back(std::move(entry));
            }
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
        kv::ClusterCoordinator coordinator(initial_nodes, coord_cfg);
        kv::KVServer server(
            [&coordinator](std::string_view line) { return coordinator.handle_line(line); },
            srv_cfg);
        std::cout << "coordinator listening on " << srv_cfg.host << ":" << server.bound_port()
                  << " (nodes=" << coordinator.node_count()
                  << ", rf=" << coord_cfg.replication_factor
                  << ", vnodes=" << coord_cfg.vnodes_per_node
                  << ", state_path="
                  << (coord_cfg.state_path.empty() ? "<none>" : coord_cfg.state_path)
                  << ")" << std::endl;
        server.run(sig_pipe[0]);
        std::cout << "coordinator shutdown complete" << std::endl;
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
