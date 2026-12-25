#pragma once

#include <arpa/inet.h>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <unistd.h>

namespace kv::net {

#ifdef MSG_NOSIGNAL
inline constexpr int kSendFlags = MSG_NOSIGNAL;
#else
inline constexpr int kSendFlags = 0;
#endif

inline bool set_nonblocking(int fd) noexcept {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return false;
    }
    return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

inline bool set_blocking(int fd) noexcept {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return false;
    }
    return ::fcntl(fd, F_SETFL, flags & ~O_NONBLOCK) == 0;
}

inline bool set_cloexec(int fd) noexcept {
    const int flags = ::fcntl(fd, F_GETFD, 0);
    if (flags < 0) {
        return false;
    }
    return ::fcntl(fd, F_SETFD, flags | FD_CLOEXEC) == 0;
}

inline bool set_tcp_nodelay(int fd) noexcept {
    int one = 1;
    return ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)) == 0;
}

inline bool create_pipe_nonblocking(int fds[2]) noexcept {
    if (::pipe(fds) != 0) {
        fds[0] = -1;
        fds[1] = -1;
        return false;
    }
    if (!set_nonblocking(fds[0]) || !set_nonblocking(fds[1]) ||
        !set_cloexec(fds[0]) || !set_cloexec(fds[1])) {
        ::close(fds[0]);
        ::close(fds[1]);
        fds[0] = -1;
        fds[1] = -1;
        return false;
    }
    return true;
}

inline void notify_pipe(int write_fd) noexcept {
    if (write_fd < 0) {
        return;
    }
    const char byte = 1;
    while (true) {
        const ssize_t n = ::write(write_fd, &byte, 1);
        if (n >= 0 || errno != EINTR) {
            break;
        }
    }
}

inline void drain_pipe(int read_fd) noexcept {
    if (read_fd < 0) {
        return;
    }
    char buf[128];
    while (true) {
        const ssize_t n = ::read(read_fd, buf, sizeof(buf));
        if (n > 0) {
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        break;
    }
}

inline int create_listen_socket(const std::string& host,
                                std::uint16_t port,
                                int backlog = 256) noexcept {
    struct addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICSERV;
    hints.ai_flags = AI_PASSIVE;

    const char* node = host.empty() ? nullptr : host.c_str();
    const std::string service = std::to_string(port);
    struct addrinfo* res = nullptr;
    if (::getaddrinfo(node, service.c_str(), &hints, &res) != 0 || res == nullptr) {
        return -1;
    }

    int listen_fd = -1;
    for (struct addrinfo* rp = res; rp != nullptr; rp = rp->ai_next) {
        const int fd = ::socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd < 0) {
            continue;
        }
        int one = 1;
        ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        if (::bind(fd, rp->ai_addr, rp->ai_addrlen) == 0 &&
            ::listen(fd, backlog) == 0 &&
            set_nonblocking(fd) &&
            set_cloexec(fd)) {
            listen_fd = fd;
            break;
        }
        ::close(fd);
    }
    ::freeaddrinfo(res);
    return listen_fd;
}

inline std::uint16_t get_bound_port(int listen_fd) noexcept {
    struct sockaddr_in addr{};
    socklen_t len = sizeof(addr);
    if (::getsockname(listen_fd, reinterpret_cast<struct sockaddr*>(&addr), &len) != 0) {
        return 0;
    }
    return ntohs(addr.sin_port);
}

inline bool send_all(int fd, std::string_view data, int timeout_ms = 5000) noexcept {
    std::size_t offset = 0;
    while (offset < data.size()) {
        const ssize_t n = ::send(fd,
                                 data.data() + offset,
                                 data.size() - offset,
                                 kSendFlags);
        if (n > 0) {
            offset += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            struct pollfd pfd{};
            pfd.fd = fd;
            pfd.events = POLLOUT;
            const int rc = ::poll(&pfd, 1, timeout_ms);
            if (rc <= 0 || (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
                return false;
            }
            continue;
        }
        return false;
    }
    return true;
}

inline int connect_tcp(const std::string& host,
                       std::uint16_t port,
                       int timeout_ms = 2000) noexcept {
    struct addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICSERV;

    const std::string service = std::to_string(port);
    struct addrinfo* res = nullptr;
    if (::getaddrinfo(host.c_str(), service.c_str(), &hints, &res) != 0 || res == nullptr) {
        return -1;
    }

    int conn_fd = -1;
    for (struct addrinfo* rp = res; rp != nullptr; rp = rp->ai_next) {
        const int fd = ::socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd < 0) {
            continue;
        }
        set_cloexec(fd);
        set_tcp_nodelay(fd);

        if (!set_nonblocking(fd)) {
            ::close(fd);
            continue;
        }

        int rc = ::connect(fd, rp->ai_addr, rp->ai_addrlen);
        if (rc < 0) {
            if (errno != EINPROGRESS) {
                ::close(fd);
                continue;
            }
            struct pollfd pfd{};
            pfd.fd = fd;
            pfd.events = POLLOUT;
            const int poll_rc = ::poll(&pfd, 1, timeout_ms);
            if (poll_rc <= 0 || (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
                ::close(fd);
                continue;
            }
            int so_err = 0;
            socklen_t err_len = sizeof(so_err);
            if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &err_len) != 0 || so_err != 0) {
                ::close(fd);
                continue;
            }
        }

        if (!set_blocking(fd)) {
            ::close(fd);
            continue;
        }

        struct timeval tv{};
        tv.tv_sec = timeout_ms / 1000;
        tv.tv_usec = (timeout_ms % 1000) * 1000;
        ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

        conn_fd = fd;
        break;
    }
    ::freeaddrinfo(res);
    return conn_fd;
}

inline bool recv_line(int fd, std::string& read_buf, std::string& out_line) noexcept {
    while (true) {
        const std::size_t nl = read_buf.find('\n');
        if (nl != std::string::npos) {
            out_line = read_buf.substr(0, nl);
            read_buf.erase(0, nl + 1);
            if (!out_line.empty() && out_line.back() == '\r') {
                out_line.pop_back();
            }
            return true;
        }
        char buf[8192];
        const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
        if (n > 0) {
            read_buf.append(buf, static_cast<std::size_t>(n));
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        return false;
    }
}

}  // namespace kv::net
