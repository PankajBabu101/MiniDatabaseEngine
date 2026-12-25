#pragma once

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "hash_ring.hpp"
#include "net.hpp"
#include "protocol.hpp"

namespace kv {

struct NodeEndpoint {
    std::string host;
    std::uint16_t port = 0;

    std::string to_string() const {
        return host + ":" + std::to_string(port);
    }
};

inline bool parse_endpoint(std::string_view spec, NodeEndpoint& out) {
    const std::size_t colon = spec.rfind(':');
    if (colon == std::string_view::npos || colon == 0 || colon + 1 >= spec.size()) {
        return false;
    }
    const std::string_view host = spec.substr(0, colon);
    const std::string port_str(spec.substr(colon + 1));

    char* end = nullptr;
    errno = 0;
    const unsigned long port = std::strtoul(port_str.c_str(), &end, 10);
    if (errno != 0 || end == port_str.c_str() || *end != '\0' || port == 0 || port > 65535) {
        return false;
    }
    out.host = std::string(host);
    out.port = static_cast<std::uint16_t>(port);
    return true;
}

/**
 * @brief Thread-safe per-node pool of persistent buffered TCP connections.
 */
class NodeConnPool {
public:
    static constexpr std::size_t kMaxIdlePerNode = 32;

    ~NodeConnPool() {
        std::lock_guard<std::mutex> lock(mutex_);
        idle_.clear();
    }

    void invalidate(const std::string& node_id) {
        std::lock_guard<std::mutex> lock(mutex_);
        idle_.erase(node_id);
    }

    void clear_cooldown(const std::string& node_id) {
        std::lock_guard<std::mutex> lock(mutex_);
        cooldown_until_.erase(node_id);
    }

    bool send_command(const std::string& node_id,
                      const NodeEndpoint& ep,
                      std::string_view cmd_line,
                      std::string& out_reply,
                      int timeout_ms = 1500) {
        if (!try_enter_circuit(node_id)) {
            return false;
        }
        bool from_pool = false;
        auto conn = acquire(node_id, ep, timeout_ms, from_pool);
        if (!conn) {
            trip_circuit(node_id);
            return false;
        }
        if (execute_once(*conn, cmd_line, out_reply)) {
            clear_cooldown(node_id);
            release(node_id, std::move(conn));
            return true;
        }
        conn.reset();
        if (!from_pool) {
            trip_circuit(node_id);
            return false;
        }

        // Pooled socket may have gone stale (e.g. after node restart); retry once on fresh socket.
        invalidate(node_id);
        bool fresh_from_pool = false;
        conn = acquire(node_id, ep, timeout_ms, fresh_from_pool);
        if (!conn) {
            trip_circuit(node_id);
            return false;
        }
        if (execute_once(*conn, cmd_line, out_reply)) {
            clear_cooldown(node_id);
            release(node_id, std::move(conn));
            return true;
        }
        trip_circuit(node_id);
        return false;
    }

    bool fetch_dump(const std::string& node_id,
                    const NodeEndpoint& ep,
                    std::vector<std::pair<std::string, std::string>>& out_entries,
                    int timeout_ms = 5000) {
        out_entries.clear();
        invalidate(node_id);

        bool from_pool = false;
        auto conn = acquire(node_id, ep, timeout_ms, from_pool);
        if (!conn) {
            return false;
        }
        if (!net::send_all(conn->fd, "DUMP\n", timeout_ms)) {
            return false;
        }

        std::string header;
        if (!net::recv_line(conn->fd, conn->read_buf, header)) {
            return false;
        }
        constexpr std::string_view kBeginPrefix = "BEGIN_DUMP ";
        if (header.rfind(kBeginPrefix, 0) != 0) {
            return false;
        }
        const std::size_t count = std::strtoull(header.c_str() + kBeginPrefix.size(), nullptr, 10);
        out_entries.reserve(count);

        for (std::size_t i = 0; i < count; ++i) {
            std::string line;
            if (!net::recv_line(conn->fd, conn->read_buf, line)) {
                return false;
            }
            constexpr std::string_view kEntryPrefix = "ENTRY ";
            if (line.rfind(kEntryPrefix, 0) != 0) {
                return false;
            }
            const std::size_t sep = line.find(' ', kEntryPrefix.size());
            if (sep == std::string::npos) {
                return false;
            }
            std::string key = line.substr(kEntryPrefix.size(), sep - kEntryPrefix.size());
            std::string val = line.substr(sep + 1);
            out_entries.emplace_back(std::move(key), std::move(val));
        }

        std::string footer;
        if (!net::recv_line(conn->fd, conn->read_buf, footer) || footer != "END_DUMP") {
            return false;
        }

        release(node_id, std::move(conn));
        return true;
    }

    bool run_batch(const std::string& node_id,
                   const NodeEndpoint& ep,
                   const std::vector<std::string>& commands,
                   int timeout_ms = 5000) {
        if (commands.empty()) {
            return true;
        }
        invalidate(node_id);

        bool from_pool = false;
        auto conn = acquire(node_id, ep, timeout_ms, from_pool);
        if (!conn) {
            return false;
        }

        constexpr std::size_t kChunk = 32;
        for (std::size_t start = 0; start < commands.size(); start += kChunk) {
            const std::size_t end = std::min(start + kChunk, commands.size());
            std::string payload;
            for (std::size_t i = start; i < end; ++i) {
                payload += commands[i];
                if (commands[i].empty() || commands[i].back() != '\n') {
                    payload += '\n';
                }
            }
            if (!net::send_all(conn->fd, payload, timeout_ms)) {
                return false;
            }
            for (std::size_t i = start; i < end; ++i) {
                std::string reply;
                if (!net::recv_line(conn->fd, conn->read_buf, reply)) {
                    return false;
                }
                if (reply.rfind("ERR ", 0) == 0) {
                    return false;
                }
            }
        }

        release(node_id, std::move(conn));
        return true;
    }

private:
    struct Conn {
        int fd = -1;
        std::string read_buf;

        explicit Conn(int sock_fd) : fd(sock_fd) {}
        ~Conn() {
            if (fd >= 0) {
                ::close(fd);
                fd = -1;
            }
        }

        Conn(const Conn&) = delete;
        Conn& operator=(const Conn&) = delete;
    };

    static bool execute_once(Conn& conn, std::string_view cmd_line, std::string& out_reply) {
        std::string wire(cmd_line);
        if (wire.empty() || wire.back() != '\n') {
            wire.push_back('\n');
        }
        if (!net::send_all(conn.fd, wire)) {
            return false;
        }
        return net::recv_line(conn.fd, conn.read_buf, out_reply);
    }

    std::unique_ptr<Conn> acquire(const std::string& node_id,
                                  const NodeEndpoint& ep,
                                  int timeout_ms,
                                  bool& out_from_pool) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto it = idle_.find(node_id);
            if (it != idle_.end() && !it->second.empty()) {
                auto conn = std::move(it->second.back());
                it->second.pop_back();
                out_from_pool = true;
                return conn;
            }
        }
        out_from_pool = false;
        const int fd = net::connect_tcp(ep.host, ep.port, timeout_ms);
        if (fd < 0) {
            return nullptr;
        }
        return std::make_unique<Conn>(fd);
    }

    void release(const std::string& node_id, std::unique_ptr<Conn> conn) {
        if (!conn) {
            return;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        auto& vec = idle_[node_id];
        if (vec.size() < kMaxIdlePerNode) {
            vec.push_back(std::move(conn));
        }
    }

    static constexpr std::chrono::milliseconds kCircuitCooldown{1500};

    bool try_enter_circuit(const std::string& node_id) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto it = cooldown_until_.find(node_id);
        if (it == cooldown_until_.end()) {
            return true;
        }
        const auto now = std::chrono::steady_clock::now();
        if (now < it->second) {
            return false;
        }
        // Half-open probe: push cooldown forward so only one concurrent caller probes.
        it->second = now + kCircuitCooldown;
        return true;
    }

    void trip_circuit(const std::string& node_id) {
        std::lock_guard<std::mutex> lock(mutex_);
        cooldown_until_[node_id] = std::chrono::steady_clock::now() + kCircuitCooldown;
    }

    std::mutex mutex_;
    std::unordered_map<std::string, std::vector<std::unique_ptr<Conn>>> idle_;
    std::unordered_map<std::string, std::chrono::steady_clock::time_point> cooldown_until_;
};

/**
 * @brief Cluster coordinator implementing FNV-1a consistent hashing, R=2 replication,
 * read failover, ADMIN_JOIN/ADMIN_LEAVE live key migration, and ADMIN_RECOVER peer catch-up.
 */
class ClusterCoordinator {
public:
    struct Config {
        std::size_t replication_factor = 2;
        std::size_t vnodes_per_node = HashRing::kDefaultVnodes;
        int rpc_timeout_ms = 1500;
        std::string state_path;
    };

    ClusterCoordinator(const std::vector<std::pair<std::string, NodeEndpoint>>& initial_nodes,
                       Config cfg)
        : cfg_(std::move(cfg)), ring_(cfg_.vnodes_per_node) {
        std::vector<std::pair<std::string, NodeEndpoint>> seed_nodes = initial_nodes;
        bool loaded_from_file = false;
        if (!cfg_.state_path.empty() &&
            std::filesystem::exists(cfg_.state_path) &&
            std::filesystem::file_size(cfg_.state_path) > 0) {
            auto loaded = load_state(cfg_.state_path);
            if (!loaded.empty()) {
                seed_nodes = std::move(loaded);
                loaded_from_file = true;
            }
        }

        for (const auto& [node_id, ep] : seed_nodes) {
            if (ring_.add_node(node_id)) {
                nodes_.emplace(node_id, ep);
            }
        }

        if (!cfg_.state_path.empty() && !loaded_from_file) {
            save_state_atomic(cfg_.state_path, nodes_);
        }
    }

    ClusterCoordinator(const ClusterCoordinator&) = delete;
    ClusterCoordinator& operator=(const ClusterCoordinator&) = delete;

    std::size_t node_count() const {
        std::shared_lock<std::shared_mutex> lock(cluster_mutex_);
        return nodes_.size();
    }

    protocol::ExecResult handle_line(std::string_view raw_line) {
        while (!raw_line.empty() && (raw_line.back() == '\r' || raw_line.back() == '\n')) {
            raw_line.remove_suffix(1);
        }
        if (raw_line.empty()) {
            return {"ERR empty command\n", false};
        }

        const std::size_t sp = raw_line.find(' ');
        const std::string_view verb =
            (sp == std::string_view::npos) ? raw_line : raw_line.substr(0, sp);
        const std::string_view rest =
            (sp == std::string_view::npos) ? std::string_view{} : raw_line.substr(sp + 1);

        if (verb == "PING") {
            return (sp == std::string_view::npos) ? protocol::ExecResult{"PONG\n", false}
                                                  : protocol::ExecResult{"ERR usage: PING\n", false};
        }
        if (verb == "QUIT") {
            return (sp == std::string_view::npos) ? protocol::ExecResult{"BYE\n", true}
                                                  : protocol::ExecResult{"ERR usage: QUIT\n", false};
        }
        if (verb == "STATS") {
            return (sp == std::string_view::npos) ? handle_stats()
                                                  : protocol::ExecResult{"ERR usage: STATS\n", false};
        }
        if (verb == "NODES") {
            return (sp == std::string_view::npos) ? handle_nodes()
                                                  : protocol::ExecResult{"ERR usage: NODES\n", false};
        }
        if (verb == "SET") {
            return handle_set(rest, sp != std::string_view::npos);
        }
        if (verb == "GET") {
            return handle_read("GET", rest, sp != std::string_view::npos);
        }
        if (verb == "EXISTS") {
            return handle_read("EXISTS", rest, sp != std::string_view::npos);
        }
        if (verb == "DEL") {
            return handle_del(rest, sp != std::string_view::npos);
        }
        if (verb == "ADMIN_JOIN") {
            return handle_admin_join(rest, sp != std::string_view::npos);
        }
        if (verb == "ADMIN_LEAVE") {
            return handle_admin_leave(rest, sp != std::string_view::npos);
        }
        if (verb == "ADMIN_RECOVER") {
            return handle_admin_recover(rest, sp != std::string_view::npos);
        }
        return {"ERR unknown command\n", false};
    }

private:
    protocol::ExecResult handle_set(std::string_view rest, bool has_args) {
        if (!has_args) {
            return {"ERR usage: SET <key> <value>\n", false};
        }
        const std::size_t sep = rest.find(' ');
        if (sep == std::string_view::npos) {
            return {"ERR usage: SET <key> <value>\n", false};
        }
        const std::string_view key = rest.substr(0, sep);
        const std::string_view val = rest.substr(sep + 1);
        if (!protocol::is_valid_key(key)) {
            return {"ERR invalid key\n", false};
        }
        if (!protocol::is_valid_value(val)) {
            return {"ERR invalid value\n", false};
        }

        std::shared_lock<std::shared_mutex> lock(cluster_mutex_);
        const auto targets = ring_.get_nodes(key, cfg_.replication_factor);
        if (targets.empty()) {
            return {"ERR no nodes in cluster\n", false};
        }

        writes_.fetch_add(1, std::memory_order_relaxed);
        const std::string wire = "REPL_SET " + std::string(key) + " " + std::string(val) + "\n";

        std::size_t acks = 0;
        for (const std::string& node_id : targets) {
            const NodeEndpoint& ep = nodes_.at(node_id);
            std::string reply;
            if (pool_.send_command(node_id, ep, wire, reply, cfg_.rpc_timeout_ms) &&
                reply == "OK") {
                ++acks;
            }
        }
        if (acks == 0) {
            return {"ERR replication failed (0 acks)\n", false};
        }
        return {"OK\n", false};
    }

    protocol::ExecResult handle_read(std::string_view cmd_name,
                                     std::string_view key,
                                     bool has_args) {
        if (!has_args || !protocol::is_valid_key(key)) {
            return {"ERR usage: " + std::string(cmd_name) + " <key>\n", false};
        }

        std::shared_lock<std::shared_mutex> lock(cluster_mutex_);
        const auto targets = ring_.get_nodes(key, cfg_.replication_factor);
        if (targets.empty()) {
            return {"ERR no nodes in cluster\n", false};
        }

        reads_.fetch_add(1, std::memory_order_relaxed);
        const std::string wire = std::string(cmd_name) + " " + std::string(key) + "\n";

        for (std::size_t i = 0; i < targets.size(); ++i) {
            const std::string& node_id = targets[i];
            const NodeEndpoint& ep = nodes_.at(node_id);
            std::string reply;
            if (pool_.send_command(node_id, ep, wire, reply, cfg_.rpc_timeout_ms) &&
                reply.rfind("ERR ", 0) != 0) {
                if (i > 0) {
                    failovers_.fetch_add(1, std::memory_order_relaxed);
                }
                return {std::move(reply) + "\n", false};
            }
        }
        return {"ERR all replicas unreachable\n", false};
    }

    protocol::ExecResult handle_del(std::string_view key, bool has_args) {
        if (!has_args || !protocol::is_valid_key(key)) {
            return {"ERR usage: DEL <key>\n", false};
        }

        std::shared_lock<std::shared_mutex> lock(cluster_mutex_);
        const auto targets = ring_.get_nodes(key, cfg_.replication_factor);
        if (targets.empty()) {
            return {"ERR no nodes in cluster\n", false};
        }

        dels_.fetch_add(1, std::memory_order_relaxed);
        const std::string wire = "REPL_DEL " + std::string(key) + "\n";

        std::size_t reachable = 0;
        std::size_t deleted = 0;
        for (const std::string& node_id : targets) {
            const NodeEndpoint& ep = nodes_.at(node_id);
            std::string reply;
            if (pool_.send_command(node_id, ep, wire, reply, cfg_.rpc_timeout_ms)) {
                if (reply == "DELETED") {
                    ++reachable;
                    ++deleted;
                } else if (reply == "NOT_FOUND") {
                    ++reachable;
                }
            }
        }
        if (reachable == 0) {
            return {"ERR replication failed (0 acks)\n", false};
        }
        return {deleted > 0 ? "DELETED\n" : "NOT_FOUND\n", false};
    }

    protocol::ExecResult handle_stats() {
        std::shared_lock<std::shared_mutex> lock(cluster_mutex_);
        std::size_t live_nodes = 0;
        std::uint64_t keys_total = 0;
        for (const auto& [node_id, ep] : nodes_) {
            std::string reply;
            if (pool_.send_command(node_id, ep, "STATS\n", reply, cfg_.rpc_timeout_ms) &&
                reply.rfind("STATS ", 0) == 0) {
                ++live_nodes;
                const std::size_t kpos = reply.find("keys=");
                if (kpos != std::string::npos) {
                    keys_total += std::strtoull(reply.c_str() + kpos + 5, nullptr, 10);
                }
            }
        }

        std::string out = "STATS nodes=" + std::to_string(ring_.node_count()) +
                          " live_nodes=" + std::to_string(live_nodes) +
                          " vnodes=" + std::to_string(ring_.vnode_count()) +
                          " rf=" + std::to_string(cfg_.replication_factor) +
                          " reads=" + std::to_string(reads_.load(std::memory_order_relaxed)) +
                          " writes=" + std::to_string(writes_.load(std::memory_order_relaxed)) +
                          " dels=" + std::to_string(dels_.load(std::memory_order_relaxed)) +
                          " failovers=" + std::to_string(failovers_.load(std::memory_order_relaxed)) +
                          " keys_total=" + std::to_string(keys_total) + "\n";
        return {std::move(out), false};
    }

    protocol::ExecResult handle_nodes() const {
        std::shared_lock<std::shared_mutex> lock(cluster_mutex_);
        std::vector<std::string> ids = ring_.nodes();
        std::string out = "NODES";
        for (const std::string& id : ids) {
            out += " " + id + "=" + nodes_.at(id).to_string();
        }
        out += "\n";
        return {std::move(out), false};
    }

    protocol::ExecResult handle_admin_join(std::string_view rest, bool has_args) {
        if (!has_args) {
            return {"ERR usage: ADMIN_JOIN <node_id> <host:port>\n", false};
        }
        std::istringstream iss{std::string(rest)};
        std::string node_id;
        std::string arg2;
        std::string arg3;
        if (!(iss >> node_id >> arg2)) {
            return {"ERR usage: ADMIN_JOIN <node_id> <host:port>\n", false};
        }
        NodeEndpoint ep;
        if (iss >> arg3) {
            if (!parse_endpoint(arg2 + ":" + arg3, ep)) {
                return {"ERR invalid endpoint\n", false};
            }
            std::string extra;
            if (iss >> extra) {
                return {"ERR usage: ADMIN_JOIN <node_id> <host:port>\n", false};
            }
        } else if (!parse_endpoint(arg2, ep)) {
            return {"ERR invalid endpoint\n", false};
        }

        if (!protocol::is_valid_key(node_id)) {
            return {"ERR invalid node_id\n", false};
        }

        std::unique_lock<std::shared_mutex> lock(cluster_mutex_);
        if (nodes_.find(node_id) != nodes_.end()) {
            return {"ERR node already exists\n", false};
        }

        std::string pong;
        if (!pool_.send_command(node_id, ep, "PING\n", pong, cfg_.rpc_timeout_ms) ||
            pong != "PONG") {
            return {"ERR new node unreachable\n", false};
        }

        // Gather existing dataset across current live nodes.
        std::unordered_map<std::string, std::string> all_kv;
        for (const auto& [existing_id, existing_ep] : nodes_) {
            std::vector<std::pair<std::string, std::string>> entries;
            if (!pool_.fetch_dump(existing_id, existing_ep, entries, 5000)) {
                return {"ERR existing node " + existing_id + " unreachable during join\n", false};
            }
            for (auto& [k, v] : entries) {
                all_kv.try_emplace(std::move(k), std::move(v));
            }
        }

        HashRing new_ring = ring_;
        new_ring.add_node(node_id);

        std::unordered_map<std::string, std::vector<std::string>> add_batches;
        std::unordered_map<std::string, std::vector<std::string>> del_batches;
        std::size_t migrated = 0;
        std::size_t removed = 0;

        for (const auto& [k, v] : all_kv) {
            const auto old_reps = ring_.get_nodes(k, cfg_.replication_factor);
            const auto new_reps = new_ring.get_nodes(k, cfg_.replication_factor);

            for (const std::string& target : new_reps) {
                if (std::find(old_reps.begin(), old_reps.end(), target) == old_reps.end()) {
                    add_batches[target].push_back("REPL_SET " + k + " " + v);
                    ++migrated;
                }
            }
            for (const std::string& old_rep : old_reps) {
                if (std::find(new_reps.begin(), new_reps.end(), old_rep) == new_reps.end()) {
                    del_batches[old_rep].push_back("REPL_DEL " + k);
                    ++removed;
                }
            }
        }

        // Copy to new replicas before updating ring or pruning displaced copies.
        for (const auto& [target_id, cmds] : add_batches) {
            const NodeEndpoint& target_ep = (target_id == node_id) ? ep : nodes_.at(target_id);
            if (!pool_.run_batch(target_id, target_ep, cmds, 5000)) {
                return {"ERR failed migrating keys to " + target_id + "\n", false};
            }
        }

        auto candidate_nodes = nodes_;
        candidate_nodes.emplace(node_id, ep);
        try {
            save_state_atomic(cfg_.state_path, candidate_nodes);
        } catch (const std::exception& ex) {
            return {"ERR failed persisting cluster state: " + std::string(ex.what()) + "\n", false};
        }

        ring_ = std::move(new_ring);
        nodes_ = std::move(candidate_nodes);

        for (const auto& [old_id, cmds] : del_batches) {
            pool_.run_batch(old_id, nodes_.at(old_id), cmds, 5000);
        }

        return {"OK joined " + node_id + " migrated=" + std::to_string(migrated) +
                    " removed=" + std::to_string(removed) + "\n",
                false};
    }

    protocol::ExecResult handle_admin_leave(std::string_view rest, bool has_args) {
        if (!has_args || !protocol::is_valid_key(rest)) {
            return {"ERR usage: ADMIN_LEAVE <node_id>\n", false};
        }
        const std::string node_id(rest);

        std::unique_lock<std::shared_mutex> lock(cluster_mutex_);
        if (nodes_.find(node_id) == nodes_.end()) {
            return {"ERR unknown node\n", false};
        }
        if (nodes_.size() <= 1) {
            return {"ERR cannot remove last node\n", false};
        }

        std::unordered_map<std::string, std::string> all_kv;
        for (const auto& [id, ep] : nodes_) {
            std::vector<std::pair<std::string, std::string>> entries;
            if (pool_.fetch_dump(id, ep, entries, 5000)) {
                for (auto& [k, v] : entries) {
                    all_kv.try_emplace(std::move(k), std::move(v));
                }
            }
        }

        HashRing new_ring = ring_;
        new_ring.remove_node(node_id);

        std::unordered_map<std::string, std::vector<std::string>> add_batches;
        std::size_t migrated = 0;

        for (const auto& [k, v] : all_kv) {
            const auto old_reps = ring_.get_nodes(k, cfg_.replication_factor);
            const auto new_reps = new_ring.get_nodes(k, cfg_.replication_factor);

            for (const std::string& target : new_reps) {
                if (std::find(old_reps.begin(), old_reps.end(), target) == old_reps.end()) {
                    add_batches[target].push_back("REPL_SET " + k + " " + v);
                    ++migrated;
                }
            }
        }

        for (const auto& [target_id, cmds] : add_batches) {
            if (!pool_.run_batch(target_id, nodes_.at(target_id), cmds, 5000)) {
                return {"ERR failed migrating keys to " + target_id + "\n", false};
            }
        }

        auto candidate_nodes = nodes_;
        candidate_nodes.erase(node_id);
        try {
            save_state_atomic(cfg_.state_path, candidate_nodes);
        } catch (const std::exception& ex) {
            return {"ERR failed persisting cluster state: " + std::string(ex.what()) + "\n", false};
        }

        ring_ = std::move(new_ring);
        nodes_ = std::move(candidate_nodes);
        pool_.invalidate(node_id);

        return {"OK left " + node_id + " migrated=" + std::to_string(migrated) + "\n", false};
    }

    protocol::ExecResult handle_admin_recover(std::string_view rest, bool has_args) {
        if (!has_args || !protocol::is_valid_key(rest)) {
            return {"ERR usage: ADMIN_RECOVER <node_id>\n", false};
        }
        const std::string node_id(rest);

        std::unique_lock<std::shared_mutex> lock(cluster_mutex_);
        const auto self_it = nodes_.find(node_id);
        if (self_it == nodes_.end()) {
            return {"ERR unknown node\n", false};
        }
        const NodeEndpoint& target_ep = self_it->second;

        pool_.invalidate(node_id);
        pool_.clear_cooldown(node_id);
        std::string pong;
        if (!pool_.send_command(node_id, target_ep, "PING\n", pong, cfg_.rpc_timeout_ms) ||
            pong != "PONG") {
            return {"ERR target node unreachable\n", false};
        }

        std::vector<std::pair<std::string, std::string>> target_entries;
        if (!pool_.fetch_dump(node_id, target_ep, target_entries, 5000)) {
            return {"ERR failed to dump target node\n", false};
        }
        std::unordered_map<std::string, std::string> target_kv;
        target_kv.reserve(target_entries.size());
        for (auto& [k, v] : target_entries) {
            target_kv.emplace(std::move(k), std::move(v));
        }

        std::unordered_map<std::string, bool> peer_ok;
        std::unordered_map<std::string, std::string> expected_for_target;
        for (const auto& [peer_id, peer_ep] : nodes_) {
            if (peer_id == node_id) {
                continue;
            }
            std::vector<std::pair<std::string, std::string>> entries;
            if (!pool_.fetch_dump(peer_id, peer_ep, entries, 5000)) {
                peer_ok[peer_id] = false;
                continue;
            }
            peer_ok[peer_id] = true;
            for (auto& [k, v] : entries) {
                const auto reps = ring_.get_nodes(k, cfg_.replication_factor);
                if (std::find(reps.begin(), reps.end(), node_id) != reps.end()) {
                    expected_for_target[k] = v;
                }
            }
        }

        std::vector<std::string> cmds;
        std::size_t synced = 0;
        std::size_t deleted = 0;

        for (const auto& [k, expected_v] : expected_for_target) {
            const auto it = target_kv.find(k);
            if (it == target_kv.end() || it->second != expected_v) {
                cmds.push_back("REPL_SET " + k + " " + expected_v);
                ++synced;
            }
        }

        for (const auto& [k, _] : target_kv) {
            if (expected_for_target.find(k) != expected_for_target.end()) {
                continue;
            }
            const auto reps = ring_.get_nodes(k, cfg_.replication_factor);
            const bool owned = std::find(reps.begin(), reps.end(), node_id) != reps.end();
            bool live_peer_missing_key = false;
            for (const std::string& rep : reps) {
                if (rep != node_id && peer_ok[rep]) {
                    live_peer_missing_key = true;
                    break;
                }
            }
            if (!owned || live_peer_missing_key) {
                cmds.push_back("REPL_DEL " + k);
                ++deleted;
            }
        }

        if (!pool_.run_batch(node_id, target_ep, cmds, 5000)) {
            return {"ERR failed applying recovery batch to " + node_id + "\n", false};
        }

        return {"OK recovered " + node_id + " synced=" + std::to_string(synced) +
                    " deleted=" + std::to_string(deleted) + "\n",
                false};
    }

    static bool write_all_fd(int fd, std::string_view data) noexcept {
        std::size_t offset = 0;
        while (offset < data.size()) {
            const ssize_t n = ::write(fd, data.data() + offset, data.size() - offset);
            if (n > 0) {
                offset += static_cast<std::size_t>(n);
                continue;
            }
            if (n < 0 && errno == EINTR) {
                continue;
            }
            return false;
        }
        return true;
    }

    static bool fsync_fd(int fd) noexcept {
        while (::fsync(fd) != 0) {
            if (errno != EINTR) {
                return false;
            }
        }
        return true;
    }

    static void save_state_atomic(const std::string& path_str,
                                  const std::unordered_map<std::string, NodeEndpoint>& nodes) {
        if (path_str.empty()) {
            return;
        }

        std::vector<std::pair<std::string, NodeEndpoint>> sorted_nodes(nodes.begin(), nodes.end());
        std::sort(sorted_nodes.begin(), sorted_nodes.end(),
                  [](const auto& a, const auto& b) { return a.first < b.first; });

        std::string payload;
        for (const auto& [node_id, ep] : sorted_nodes) {
            payload += node_id;
            payload += '=';
            payload += ep.to_string();
            payload += '\n';
        }

        const std::filesystem::path target(path_str);
        const std::filesystem::path parent = target.parent_path();
        if (!parent.empty()) {
            std::filesystem::create_directories(parent);
        }

        std::filesystem::path tmp_path = target;
        tmp_path += ".tmp";

        const int fd = ::open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        if (fd < 0) {
            throw std::runtime_error("open failed for '" + tmp_path.string() +
                                     "': " + std::strerror(errno));
        }

        if (!write_all_fd(fd, payload)) {
            const int saved_errno = errno;
            ::close(fd);
            ::unlink(tmp_path.c_str());
            throw std::runtime_error("write failed for '" + tmp_path.string() +
                                     "': " + std::strerror(saved_errno));
        }
        if (!fsync_fd(fd)) {
            const int saved_errno = errno;
            ::close(fd);
            ::unlink(tmp_path.c_str());
            throw std::runtime_error("fsync failed for '" + tmp_path.string() +
                                     "': " + std::strerror(saved_errno));
        }
        if (::close(fd) != 0) {
            const int saved_errno = errno;
            ::unlink(tmp_path.c_str());
            throw std::runtime_error("close failed for '" + tmp_path.string() +
                                     "': " + std::strerror(saved_errno));
        }
        if (::rename(tmp_path.c_str(), target.c_str()) != 0) {
            const int saved_errno = errno;
            ::unlink(tmp_path.c_str());
            throw std::runtime_error("rename failed to '" + target.string() +
                                     "': " + std::strerror(saved_errno));
        }

        const std::filesystem::path sync_dir = parent.empty() ? std::filesystem::path(".") : parent;
        const int dir_fd = ::open(sync_dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (dir_fd < 0) {
            throw std::runtime_error("open dir failed for '" + sync_dir.string() +
                                     "': " + std::strerror(errno));
        }
        const bool dir_ok = fsync_fd(dir_fd);
        const int dir_errno = errno;
        ::close(dir_fd);
        if (!dir_ok) {
            throw std::runtime_error("fsync dir failed for '" + sync_dir.string() +
                                     "': " + std::strerror(dir_errno));
        }
    }

    static std::vector<std::pair<std::string, NodeEndpoint>> load_state(const std::string& path_str) {
        std::ifstream in(path_str);
        if (!in.is_open()) {
            throw std::runtime_error("Failed to open coordinator state file '" + path_str + "'");
        }

        std::vector<std::pair<std::string, NodeEndpoint>> out;
        std::unordered_set<std::string> seen;
        std::string line;
        std::size_t line_no = 0;

        while (std::getline(in, line)) {
            ++line_no;
            if (!line.empty() && line.back() == '\r') {
                line.pop_back();
            }

            const std::size_t first_non_ws = line.find_first_not_of(" \t");
            if (first_non_ws == std::string::npos) {
                continue;  // Ignore blank lines
            }
            const std::size_t last_non_ws = line.find_last_not_of(" \t");
            const std::string trimmed = line.substr(first_non_ws, last_non_ws - first_non_ws + 1);

            const std::size_t eq = trimmed.find('=');
            if (eq == std::string::npos || eq == 0 || eq + 1 >= trimmed.size()) {
                throw std::runtime_error("Malformed entry in '" + path_str +
                                         "' at line " + std::to_string(line_no));
            }
            const std::string node_id = trimmed.substr(0, eq);
            const std::string ep_str = trimmed.substr(eq + 1);
            if (!protocol::is_valid_key(node_id)) {
                throw std::runtime_error("Invalid node_id in '" + path_str +
                                         "' at line " + std::to_string(line_no));
            }
            NodeEndpoint ep;
            if (!parse_endpoint(ep_str, ep)) {
                throw std::runtime_error("Invalid endpoint in '" + path_str +
                                         "' at line " + std::to_string(line_no));
            }
            if (!seen.insert(node_id).second) {
                throw std::runtime_error("Duplicate node_id '" + node_id + "' in '" + path_str +
                                         "' at line " + std::to_string(line_no));
            }
            out.emplace_back(node_id, std::move(ep));
        }

        if (in.bad()) {
            throw std::runtime_error("I/O error reading coordinator state file '" + path_str + "'");
        }
        return out;
    }

    Config cfg_;
    mutable std::shared_mutex cluster_mutex_;
    HashRing ring_;
    std::unordered_map<std::string, NodeEndpoint> nodes_;
    NodeConnPool pool_;

    std::atomic<std::uint64_t> reads_{0};
    std::atomic<std::uint64_t> writes_{0};
    std::atomic<std::uint64_t> dels_{0};
    std::atomic<std::uint64_t> failovers_{0};
};

}  // namespace kv
