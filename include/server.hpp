#pragma once

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <unordered_map>
#include <utility>
#include <vector>

#include "kv_store.hpp"
#include "net.hpp"
#include "protocol.hpp"
#include "thread_pool.hpp"

namespace kv {

/**
 * @brief Non-blocking poll() reactor dispatching per-request tasks to a bounded ThreadPool.
 *
 * Socket reads occur solely on the reactor thread while in_flight == false; socket writes
 * occur solely on a ThreadPool worker while in_flight == true. Per-connection sequential
 * command ordering is preserved across pipelined requests.
 */
class KVServer {
public:
    using LineHandler = std::function<protocol::ExecResult(std::string_view)>;

    struct Config {
        std::string host = "0.0.0.0";
        std::uint16_t port = 9001;
        std::size_t num_workers = 8;
        std::size_t max_queue_size = 1024;
        std::size_t max_line_bytes = 1024 * 1024;
    };

    KVServer(LineHandler handler, Config cfg)
        : handler_(std::move(handler)),
          cfg_(std::move(cfg)),
          pool_(cfg_.num_workers, cfg_.max_queue_size) {
        if (!handler_) {
            throw std::invalid_argument("KVServer requires a valid line handler");
        }
        if (!net::create_pipe_nonblocking(wake_pipe_)) {
            throw std::runtime_error("Failed to create server wakeup pipe");
        }
        listen_fd_ = net::create_listen_socket(cfg_.host, cfg_.port);
        if (listen_fd_ < 0) {
            close_fd(wake_pipe_[0]);
            close_fd(wake_pipe_[1]);
            throw std::runtime_error("Failed to bind/listen on " + cfg_.host + ":" +
                                     std::to_string(cfg_.port));
        }
        bound_port_ = net::get_bound_port(listen_fd_);
    }

    KVServer(KVStore& store, Config cfg)
        : KVServer(
              [&store](std::string_view line) {
                  return protocol::execute_command(protocol::parse_command(line), store);
              },
              std::move(cfg)) {}

    ~KVServer() {
        request_stop();
        pool_.shutdown();
        cleanup_fds();
    }

    KVServer(const KVServer&) = delete;
    KVServer& operator=(const KVServer&) = delete;
    KVServer(KVServer&&) = delete;
    KVServer& operator=(KVServer&&) = delete;

    std::uint16_t bound_port() const noexcept {
        return bound_port_;
    }

    /**
     * @brief Signal the reactor loop to exit cleanly. Safe to call from another thread.
     */
    void request_stop() noexcept {
        std::lock_guard<std::mutex> lock(wake_mutex_);
        stop_requested_.store(true, std::memory_order_release);
        net::notify_pipe(wake_pipe_[1]);
    }

    /**
     * @brief Run the reactor loop until request_stop() or readability on signal_stop_fd.
     */
    void run(int signal_stop_fd = -1) {
        while (!stop_requested_.load(std::memory_order_acquire)) {
            std::vector<struct pollfd> pfds;
            pfds.reserve(3 + conns_.size());

            const std::size_t wake_idx = pfds.size();
            pfds.push_back({wake_pipe_[0], POLLIN, 0});

            std::size_t sig_idx = static_cast<std::size_t>(-1);
            if (signal_stop_fd >= 0) {
                sig_idx = pfds.size();
                pfds.push_back({signal_stop_fd, POLLIN, 0});
            }

            const std::size_t listen_idx = pfds.size();
            pfds.push_back({listen_fd_, POLLIN, 0});

            std::vector<int> watched_fds;
            watched_fds.reserve(conns_.size());
            for (const auto& [fd, conn] : conns_) {
                if (!conn->in_flight) {
                    pfds.push_back({fd, POLLIN, 0});
                    watched_fds.push_back(fd);
                }
            }

            const int rc = ::poll(pfds.data(), static_cast<nfds_t>(pfds.size()), -1);
            if (rc < 0) {
                if (errno == EINTR) {
                    continue;
                }
                break;
            }

            if (sig_idx != static_cast<std::size_t>(-1) &&
                (pfds[sig_idx].revents & POLLIN) != 0) {
                net::drain_pipe(signal_stop_fd);
                stop_requested_.store(true, std::memory_order_release);
                break;
            }

            if ((pfds[wake_idx].revents & POLLIN) != 0) {
                net::drain_pipe(wake_pipe_[0]);
                reclaim_completed();
            }

            if (stop_requested_.load(std::memory_order_acquire)) {
                break;
            }

            if ((pfds[listen_idx].revents & POLLIN) != 0) {
                accept_pending();
            }

            const std::size_t client_start = listen_idx + 1;
            for (std::size_t i = 0; i < watched_fds.size(); ++i) {
                const short revents = pfds[client_start + i].revents;
                if (revents != 0) {
                    handle_client_event(watched_fds[i], revents);
                }
            }
        }

        pool_.shutdown();
        cleanup_fds();
    }

private:
    struct Conn {
        int fd = -1;
        std::string read_buf;
        bool in_flight = false;
        bool peer_eof = false;
    };

    struct CompletedConn {
        int fd;
        bool keep_open;
    };

    static void close_fd(int& fd) noexcept {
        if (fd >= 0) {
            ::close(fd);
            fd = -1;
        }
    }

    void close_conn(int fd) {
        const auto it = conns_.find(fd);
        if (it != conns_.end()) {
            ::close(fd);
            conns_.erase(it);
        }
    }

    void cleanup_fds() noexcept {
        for (const auto& [fd, conn] : conns_) {
            ::close(fd);
        }
        conns_.clear();
        close_fd(listen_fd_);
        {
            std::lock_guard<std::mutex> lock(wake_mutex_);
            close_fd(wake_pipe_[1]);
        }
        close_fd(wake_pipe_[0]);
    }

    void accept_pending() {
        while (true) {
            const int client_fd = ::accept(listen_fd_, nullptr, nullptr);
            if (client_fd < 0) {
                if (errno == EINTR) {
                    continue;
                }
                break;
            }
            if (!net::set_nonblocking(client_fd) || !net::set_cloexec(client_fd)) {
                ::close(client_fd);
                continue;
            }
            net::set_tcp_nodelay(client_fd);

            auto conn = std::make_unique<Conn>();
            conn->fd = client_fd;
            conns_.emplace(client_fd, std::move(conn));
        }
    }

    void handle_client_event(int fd, short revents) {
        const auto it = conns_.find(fd);
        if (it == conns_.end()) {
            return;
        }
        Conn& conn = *it->second;

        if ((revents & (POLLERR | POLLNVAL)) != 0) {
            close_conn(fd);
            return;
        }

        if ((revents & (POLLIN | POLLHUP)) != 0) {
            char buf[8192];
            while (true) {
                const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
                if (n > 0) {
                    conn.read_buf.append(buf, static_cast<std::size_t>(n));
                    if (conn.read_buf.size() > cfg_.max_line_bytes) {
                        net::send_all(fd, "ERR line too long\n", 200);
                        close_conn(fd);
                        return;
                    }
                    continue;
                }
                if (n == 0) {
                    conn.peer_eof = true;
                    break;
                }
                if (errno == EINTR) {
                    continue;
                }
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    break;
                }
                close_conn(fd);
                return;
            }
        }

        if (!dispatch_next_line(conn)) {
            close_conn(fd);
        }
    }

    bool dispatch_next_line(Conn& conn) {
        if (conn.in_flight) {
            return true;
        }

        const std::size_t nl = conn.read_buf.find('\n');
        if (nl == std::string::npos) {
            return !conn.peer_eof;
        }

        std::string line = conn.read_buf.substr(0, nl);
        conn.read_buf.erase(0, nl + 1);
        conn.in_flight = true;

        const int fd = conn.fd;
        const bool accepted = pool_.try_enqueue([this, fd, line = std::move(line)]() {
            const protocol::ExecResult result = handler_(line);
            const bool write_ok = net::send_all(fd, result.response);
            {
                std::lock_guard<std::mutex> lock(completed_mutex_);
                completed_.push_back({fd, write_ok && !result.close_connection});
            }
            net::notify_pipe(wake_pipe_[1]);
        });

        if (!accepted) {
            conn.in_flight = false;
            return net::send_all(fd, "ERR BUSY\n", 200);
        }
        return true;
    }

    void reclaim_completed() {
        std::vector<CompletedConn> done;
        {
            std::lock_guard<std::mutex> lock(completed_mutex_);
            done.swap(completed_);
        }

        for (const CompletedConn& item : done) {
            const auto it = conns_.find(item.fd);
            if (it == conns_.end()) {
                continue;
            }
            if (!item.keep_open) {
                close_conn(item.fd);
                continue;
            }
            it->second->in_flight = false;
            if (!dispatch_next_line(*it->second)) {
                close_conn(item.fd);
            }
        }
    }

    LineHandler handler_;
    Config cfg_;
    ThreadPool pool_;

    int listen_fd_ = -1;
    int wake_pipe_[2]{-1, -1};
    std::mutex wake_mutex_;
    std::uint16_t bound_port_ = 0;
    std::atomic<bool> stop_requested_{false};

    std::unordered_map<int, std::unique_ptr<Conn>> conns_;

    std::mutex completed_mutex_;
    std::vector<CompletedConn> completed_;
};

}  // namespace kv
