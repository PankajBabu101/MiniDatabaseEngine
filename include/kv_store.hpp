#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "wal.hpp"

namespace kv {

/**
 * @brief Thread-safe in-memory key-value engine using std::shared_mutex.
 *
 * Read operations acquire std::shared_lock for concurrent access while updating
 * operation metrics via relaxed atomics. Mutations acquire std::unique_lock.
 */
class KVStore {
public:
    struct Stats {
        std::size_t keys = 0;
        std::uint64_t gets = 0;
        std::uint64_t sets = 0;
        std::uint64_t dels = 0;
        std::uint64_t hits = 0;
        std::uint64_t misses = 0;
    };

    explicit KVStore(WAL* wal = nullptr) : wal_(wal) {}
    ~KVStore() = default;

    KVStore(const KVStore&) = delete;
    KVStore& operator=(const KVStore&) = delete;
    KVStore(KVStore&&) = delete;
    KVStore& operator=(KVStore&&) = delete;

    /**
     * @brief Fetch the value for key under a shared reader lock.
     */
    std::optional<std::string> get(const std::string& key) const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        const auto it = data_.find(key);
        if (it == data_.end()) {
            misses_.fetch_add(1, std::memory_order_relaxed);
            return std::nullopt;
        }
        hits_.fetch_add(1, std::memory_order_relaxed);
        return it->second;
    }

    /**
     * @brief Check whether key exists under a shared reader lock.
     */
    bool exists(const std::string& key) const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return data_.find(key) != data_.end();
    }

    /**
     * @brief Replay WAL records into the in-memory store under an exclusive lock.
     */
    WAL::ReplayStats recover_from_wal() {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (!wal_) {
            return {};
        }
        data_.clear();
        return wal_->replay([this](WAL::Op op, std::string key, std::string val) {
            if (op == WAL::Op::Set) {
                data_.insert_or_assign(std::move(key), std::move(val));
            } else if (op == WAL::Op::Del) {
                data_.erase(key);
            }
        });
    }

    /**
     * @brief Insert or overwrite key with value under an exclusive writer lock.
     *
     * Appends to the WAL before updating memory so WAL and map ordering stay identical.
     */
    void set(const std::string& key, std::string value) {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (wal_) {
            wal_->append_set(key, value);
        }
        data_.insert_or_assign(key, std::move(value));
        sets_.fetch_add(1, std::memory_order_relaxed);
    }

    /**
     * @brief Delete key if present under an exclusive writer lock.
     * @return true if key existed and was removed, false otherwise.
     */
    bool del(const std::string& key) {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        dels_.fetch_add(1, std::memory_order_relaxed);
        const auto it = data_.find(key);
        if (it == data_.end()) {
            return false;
        }
        if (wal_) {
            wal_->append_del(key);
        }
        data_.erase(it);
        return true;
    }

    /**
     * @brief Remove all entries under an exclusive writer lock.
     */
    void clear() {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        data_.clear();
    }

    /**
     * @brief Return the number of stored keys under a shared reader lock.
     */
    std::size_t size() const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return data_.size();
    }

    /**
     * @brief Return a point-in-time snapshot of key count and operation counters.
     */
    Stats stats() const {
        Stats out;
        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            out.keys = data_.size();
        }
        out.hits = hits_.load(std::memory_order_relaxed);
        out.misses = misses_.load(std::memory_order_relaxed);
        out.gets = out.hits + out.misses;
        out.sets = sets_.load(std::memory_order_relaxed);
        out.dels = dels_.load(std::memory_order_relaxed);
        return out;
    }

    /**
     * @brief Return a sorted snapshot of all key-value pairs under a shared reader lock.
     */
    std::vector<std::pair<std::string, std::string>> dump() const {
        std::vector<std::pair<std::string, std::string>> entries;
        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            entries.reserve(data_.size());
            for (const auto& [k, v] : data_) {
                entries.emplace_back(k, v);
            }
        }
        std::sort(entries.begin(), entries.end(),
                  [](const auto& a, const auto& b) { return a.first < b.first; });
        return entries;
    }

private:
    WAL* wal_ = nullptr;
    mutable std::shared_mutex mutex_;
    std::unordered_map<std::string, std::string> data_;

    std::atomic<std::uint64_t> sets_{0};
    std::atomic<std::uint64_t> dels_{0};
    mutable std::atomic<std::uint64_t> hits_{0};
    mutable std::atomic<std::uint64_t> misses_{0};
};

}  // namespace kv
