#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace kv {

/**
 * @brief Consistent hash ring using 64-bit FNV-1a and virtual nodes.
 */
class HashRing {
public:
    static constexpr std::size_t kDefaultVnodes = 100;

    /**
     * @brief Compute 64-bit FNV-1a hash of a byte slice.
     */
    static std::uint64_t fnv1a_64(std::string_view data) noexcept {
        constexpr std::uint64_t kOffsetBasis = 14695981039346656037ULL;
        constexpr std::uint64_t kPrime = 1099511628211ULL;
        std::uint64_t hash = kOffsetBasis;
        for (unsigned char ch : data) {
            hash ^= ch;
            hash *= kPrime;
        }
        return hash;
    }

    explicit HashRing(std::size_t vnodes_per_node = kDefaultVnodes)
        : vnodes_per_node_(vnodes_per_node) {
        if (vnodes_per_node_ == 0) {
            throw std::invalid_argument("HashRing requires vnodes_per_node > 0");
        }
    }

    bool add_node(const std::string& node_id) {
        if (node_id.empty() || nodes_.find(node_id) != nodes_.end()) {
            return false;
        }
        nodes_.insert(node_id);
        for (std::size_t v = 0; v < vnodes_per_node_; ++v) {
            std::uint64_t token = vnode_hash(node_id, v);
            while (ring_.find(token) != ring_.end()) {
                ++token;
            }
            ring_.emplace(token, node_id);
        }
        return true;
    }

    bool remove_node(const std::string& node_id) {
        if (nodes_.erase(node_id) == 0) {
            return false;
        }
        for (auto it = ring_.begin(); it != ring_.end();) {
            if (it->second == node_id) {
                it = ring_.erase(it);
            } else {
                ++it;
            }
        }
        return true;
    }

    bool has_node(const std::string& node_id) const {
        return nodes_.find(node_id) != nodes_.end();
    }

    std::size_t node_count() const noexcept {
        return nodes_.size();
    }

    std::size_t vnode_count() const noexcept {
        return ring_.size();
    }

    std::size_t vnodes_per_node() const noexcept {
        return vnodes_per_node_;
    }

    std::vector<std::string> nodes() const {
        return {nodes_.begin(), nodes_.end()};
    }

    /**
     * @brief Return up to replication_factor distinct physical node IDs for key,
     * walking clockwise from fnv1a_64(key).
     */
    std::vector<std::string> get_nodes(std::string_view key,
                                       std::size_t replication_factor = 2) const {
        std::vector<std::string> targets;
        if (ring_.empty() || replication_factor == 0) {
            return targets;
        }

        const std::size_t limit = std::min(replication_factor, nodes_.size());
        targets.reserve(limit);

        const std::uint64_t key_hash = ring_hash(key);
        auto it = ring_.lower_bound(key_hash);
        if (it == ring_.end()) {
            it = ring_.begin();
        }

        const std::size_t total_tokens = ring_.size();
        for (std::size_t scanned = 0; scanned < total_tokens && targets.size() < limit; ++scanned) {
            const std::string& candidate = it->second;
            if (std::find(targets.begin(), targets.end(), candidate) == targets.end()) {
                targets.push_back(candidate);
            }
            ++it;
            if (it == ring_.end()) {
                it = ring_.begin();
            }
        }
        return targets;
    }

    std::string primary_node(std::string_view key) const {
        auto list = get_nodes(key, 1);
        return list.empty() ? std::string{} : list.front();
    }

private:
    static std::uint64_t ring_hash(std::string_view data) noexcept {
        std::uint64_t h = fnv1a_64(data);
        std::uint8_t bytes[8];
        for (int i = 0; i < 8; ++i) {
            bytes[i] = static_cast<std::uint8_t>((h >> (i * 8)) & 0xFFu);
        }
        return fnv1a_64(std::string_view(reinterpret_cast<const char*>(bytes), sizeof(bytes)));
    }

    static std::uint64_t vnode_hash(const std::string& node_id, std::size_t vnode_idx) {
        return ring_hash(node_id + "#" + std::to_string(vnode_idx));
    }

    std::size_t vnodes_per_node_;
    std::set<std::string> nodes_;
    std::map<std::uint64_t, std::string> ring_;
};

}  // namespace kv
