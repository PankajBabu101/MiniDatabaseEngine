#pragma once

#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <functional>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>
#include <vector>

namespace kv {

namespace detail {

constexpr std::array<std::uint32_t, 256> make_crc32_table() noexcept {
    std::array<std::uint32_t, 256> table{};
    for (std::uint32_t i = 0; i < 256; ++i) {
        std::uint32_t c = i;
        for (int j = 0; j < 8; ++j) {
            c = (c & 1u) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
        }
        table[i] = c;
    }
    return table;
}

inline constexpr std::array<std::uint32_t, 256> kCrc32Table = make_crc32_table();

}  // namespace detail

/**
 * @brief POSIX Write-Ahead Log with length-prefixed CRC32 records.
 *
 * Binary record format (little-endian):
 *   [payload_len: uint32][crc32: uint32][payload: payload_len bytes]
 * where payload is:
 *   [op: uint8 (1=SET, 2=DEL)][key_len: uint32][key][val_len: uint32][val]
 */
class WAL {
public:
    enum class Op : std::uint8_t {
        Set = 1,
        Del = 2,
    };

    struct ReplayStats {
        std::size_t records_replayed = 0;
        std::size_t valid_bytes = 0;
        std::size_t truncated_tail_bytes = 0;
    };

    static constexpr std::size_t kHeaderBytes = 8;
    static constexpr std::uint32_t kMinPayloadBytes = 1 + 4 + 1 + 4;  // op + key_len + >=1B key + val_len
    static constexpr std::uint32_t kMaxPayloadBytes = 64u * 1024u * 1024u;

    /**
     * @brief Compute IEEE 802.3 CRC32 over a byte buffer.
     */
    static std::uint32_t crc32(const std::uint8_t* data, std::size_t len) noexcept {
        std::uint32_t crc = 0xFFFFFFFFu;
        for (std::size_t i = 0; i < len; ++i) {
            crc = detail::kCrc32Table[(crc ^ data[i]) & 0xFFu] ^ (crc >> 8);
        }
        return crc ^ 0xFFFFFFFFu;
    }

    static std::uint32_t crc32(std::string_view sv) noexcept {
        return crc32(reinterpret_cast<const std::uint8_t*>(sv.data()), sv.size());
    }

    explicit WAL(std::filesystem::path file_path, bool fsync_enabled = true)
        : path_(std::move(file_path)), fsync_enabled_(fsync_enabled) {
        const std::filesystem::path parent = path_.parent_path();
        if (!parent.empty()) {
            std::filesystem::create_directories(parent);
        }

        fd_ = ::open(path_.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
        if (fd_ < 0) {
            throw std::runtime_error("Failed to open WAL file '" + path_.string() +
                                     "': " + std::strerror(errno));
        }

        struct stat st{};
        if (::fstat(fd_, &st) != 0) {
            const int saved_errno = errno;
            ::close(fd_);
            fd_ = -1;
            throw std::runtime_error("fstat failed on WAL '" + path_.string() +
                                     "': " + std::strerror(saved_errno));
        }
        write_offset_ = ::lseek(fd_, 0, SEEK_END);
        if (write_offset_ < 0) {
            write_offset_ = st.st_size;
        }

        if (fsync_enabled_ && !parent.empty()) {
            fsync_directory(parent);
        }
    }

    ~WAL() {
        close();
    }

    WAL(const WAL&) = delete;
    WAL& operator=(const WAL&) = delete;
    WAL(WAL&&) = delete;
    WAL& operator=(WAL&&) = delete;

    /**
     * @brief Replay all valid prefix records from offset 0 and truncate any torn tail.
     */
    ReplayStats replay(const std::function<void(Op, std::string, std::string)>& on_record) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (fd_ < 0) {
            throw std::runtime_error("WAL is closed");
        }

        struct stat st{};
        if (::fstat(fd_, &st) != 0) {
            throw std::runtime_error("fstat failed on WAL: " + std::string(std::strerror(errno)));
        }

        ReplayStats stats;
        off_t offset = 0;
        bool truncated = false;

        while (true) {
            std::uint8_t hdr[kHeaderBytes];
            const ssize_t hdr_read = pread_exact(fd_, hdr, kHeaderBytes, offset);
            if (hdr_read == 0) {
                break;
            }
            if (hdr_read < 0) {
                throw std::runtime_error("pread header failed on WAL: " +
                                         std::string(std::strerror(errno)));
            }
            if (static_cast<std::size_t>(hdr_read) < kHeaderBytes) {
                truncated = true;
                break;
            }

            const std::uint32_t payload_len = read_u32_le(hdr);
            const std::uint32_t expected_crc = read_u32_le(hdr + 4);
            if (payload_len < kMinPayloadBytes || payload_len > kMaxPayloadBytes) {
                truncated = true;
                break;
            }

            std::vector<std::uint8_t> payload(payload_len);
            const ssize_t body_read =
                pread_exact(fd_, payload.data(), payload_len, offset + static_cast<off_t>(kHeaderBytes));
            if (body_read < 0) {
                throw std::runtime_error("pread payload failed on WAL: " +
                                         std::string(std::strerror(errno)));
            }
            if (static_cast<std::uint32_t>(body_read) < payload_len) {
                truncated = true;
                break;
            }

            if (crc32(payload.data(), payload.size()) != expected_crc) {
                truncated = true;
                break;
            }

            const std::uint8_t op_raw = payload[0];
            if (op_raw != static_cast<std::uint8_t>(Op::Set) &&
                op_raw != static_cast<std::uint8_t>(Op::Del)) {
                truncated = true;
                break;
            }
            const Op op = static_cast<Op>(op_raw);

            const std::uint32_t key_len = read_u32_le(payload.data() + 1);
            if (key_len == 0 || static_cast<std::uint64_t>(key_len) + 9u > payload_len) {
                truncated = true;
                break;
            }
            const std::uint32_t val_len = read_u32_le(payload.data() + 5 + key_len);
            if (static_cast<std::uint64_t>(key_len) + 9u + val_len != payload_len) {
                truncated = true;
                break;
            }
            if (op == Op::Del && val_len != 0) {
                truncated = true;
                break;
            }

            std::string key(reinterpret_cast<const char*>(payload.data() + 5), key_len);
            std::string val(reinterpret_cast<const char*>(payload.data() + 9 + key_len), val_len);
            on_record(op, std::move(key), std::move(val));

            offset += static_cast<off_t>(kHeaderBytes + payload_len);
            ++stats.records_replayed;
        }

        const off_t file_size = st.st_size;
        if (truncated || file_size != offset) {
            if (file_size > offset) {
                stats.truncated_tail_bytes = static_cast<std::size_t>(file_size - offset);
            }
            if (::ftruncate(fd_, offset) != 0) {
                throw std::runtime_error("ftruncate failed on WAL: " +
                                         std::string(std::strerror(errno)));
            }
            if (fsync_enabled_ && !fsync_fd(fd_)) {
                throw std::runtime_error("fsync after WAL truncate failed: " +
                                         std::string(std::strerror(errno)));
            }
        }

        if (::lseek(fd_, offset, SEEK_SET) < 0) {
            throw std::runtime_error("lseek failed on WAL: " + std::string(std::strerror(errno)));
        }

        write_offset_ = offset;
        stats.valid_bytes = static_cast<std::size_t>(offset);
        return stats;
    }

    void append_set(std::string_view key, std::string_view value) {
        append_record(Op::Set, key, value);
    }

    void append_del(std::string_view key) {
        append_record(Op::Del, key, std::string_view{});
    }

    void sync() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (fd_ >= 0 && !fsync_fd(fd_)) {
            throw std::runtime_error("fsync failed on WAL: " + std::string(std::strerror(errno)));
        }
    }

    void close() noexcept {
        std::lock_guard<std::mutex> lock(mutex_);
        if (fd_ >= 0) {
            if (fsync_enabled_) {
                fsync_fd(fd_);
            }
            ::close(fd_);
            fd_ = -1;
        }
    }

    const std::filesystem::path& path() const noexcept {
        return path_;
    }

    bool fsync_enabled() const noexcept {
        return fsync_enabled_;
    }

    std::size_t file_size_bytes() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return static_cast<std::size_t>(write_offset_);
    }

private:
    static void write_u32_le(std::uint8_t* dst, std::uint32_t v) noexcept {
        dst[0] = static_cast<std::uint8_t>(v & 0xFFu);
        dst[1] = static_cast<std::uint8_t>((v >> 8) & 0xFFu);
        dst[2] = static_cast<std::uint8_t>((v >> 16) & 0xFFu);
        dst[3] = static_cast<std::uint8_t>((v >> 24) & 0xFFu);
    }

    static std::uint32_t read_u32_le(const std::uint8_t* src) noexcept {
        return static_cast<std::uint32_t>(src[0]) |
               (static_cast<std::uint32_t>(src[1]) << 8) |
               (static_cast<std::uint32_t>(src[2]) << 16) |
               (static_cast<std::uint32_t>(src[3]) << 24);
    }

    static ssize_t pread_exact(int fd, std::uint8_t* dst, std::size_t len, off_t offset) noexcept {
        std::size_t total = 0;
        while (total < len) {
            const ssize_t n = ::pread(fd, dst + total, len - total, offset + static_cast<off_t>(total));
            if (n > 0) {
                total += static_cast<std::size_t>(n);
                continue;
            }
            if (n == 0) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        return static_cast<ssize_t>(total);
    }

    static bool write_all(int fd, const std::uint8_t* src, std::size_t len) noexcept {
        std::size_t total = 0;
        while (total < len) {
            const ssize_t n = ::write(fd, src + total, len - total);
            if (n > 0) {
                total += static_cast<std::size_t>(n);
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

    static void fsync_directory(const std::filesystem::path& dir) noexcept {
        const int dir_fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (dir_fd >= 0) {
            fsync_fd(dir_fd);
            ::close(dir_fd);
        }
    }

    void append_record(Op op, std::string_view key, std::string_view value) {
        if (key.empty()) {
            throw std::invalid_argument("WAL key must not be empty");
        }
        const std::uint64_t payload_len_u64 = 1ull + 4ull + key.size() + 4ull + value.size();
        if (payload_len_u64 > kMaxPayloadBytes) {
            throw std::invalid_argument("WAL record exceeds maximum payload size");
        }
        const std::uint32_t payload_len = static_cast<std::uint32_t>(payload_len_u64);

        std::vector<std::uint8_t> frame(kHeaderBytes + payload_len);
        std::uint8_t* payload = frame.data() + kHeaderBytes;
        payload[0] = static_cast<std::uint8_t>(op);
        write_u32_le(payload + 1, static_cast<std::uint32_t>(key.size()));
        std::memcpy(payload + 5, key.data(), key.size());
        write_u32_le(payload + 5 + key.size(), static_cast<std::uint32_t>(value.size()));
        if (!value.empty()) {
            std::memcpy(payload + 9 + key.size(), value.data(), value.size());
        }

        const std::uint32_t checksum = crc32(payload, payload_len);
        write_u32_le(frame.data(), payload_len);
        write_u32_le(frame.data() + 4, checksum);

        std::lock_guard<std::mutex> lock(mutex_);
        if (fd_ < 0) {
            throw std::runtime_error("WAL is closed");
        }

        const off_t prev_offset = write_offset_;
        if (!write_all(fd_, frame.data(), frame.size())) {
            const int saved_errno = errno;
            if (::ftruncate(fd_, prev_offset) == 0) {
                ::lseek(fd_, prev_offset, SEEK_SET);
            }
            throw std::runtime_error("write failed on WAL: " + std::string(std::strerror(saved_errno)));
        }

        if (fsync_enabled_ && !fsync_fd(fd_)) {
            const int saved_errno = errno;
            if (::ftruncate(fd_, prev_offset) == 0) {
                ::lseek(fd_, prev_offset, SEEK_SET);
            }
            throw std::runtime_error("fsync failed on WAL: " + std::string(std::strerror(saved_errno)));
        }

        write_offset_ += static_cast<off_t>(frame.size());
    }

    const std::filesystem::path path_;
    const bool fsync_enabled_;

    mutable std::mutex mutex_;
    int fd_ = -1;
    off_t write_offset_ = 0;
};

}  // namespace kv
