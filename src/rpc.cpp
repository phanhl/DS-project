#include "rpc.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

#include "common.h"

namespace kv::rpc {

namespace {

constexpr uint32_t kMaxFrame = 256u << 20; // refuse anything bigger (garbage or attack)

void putU32(std::string& out, uint32_t v) {
    const char bytes[4] = {static_cast<char>(v >> 24), static_cast<char>(v >> 16), static_cast<char>(v >> 8), static_cast<char>(v)};
    out.append(bytes, 4);
}

uint32_t getU32(const char* p) {
    const auto* u = reinterpret_cast<const unsigned char*>(p);
    return (uint32_t{u[0]} << 24) | (uint32_t{u[1]} << 16) | (uint32_t{u[2]} << 8) | u[3];
}

bool sendAll(int fd, const std::string& data) {
    for (size_t sent = 0; sent < data.size();) {
        const ssize_t n = ::send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        sent += static_cast<size_t>(n);
    }
    return true;
}

bool recvAll(int fd, char* out, size_t size) {
    for (size_t got = 0; got < size;) {
        const ssize_t n = ::recv(fd, out + got, size - got, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false; // closed, error or timeout
        got += static_cast<size_t>(n);
    }
    return true;
}

void setTimeouts(int fd, int ms) {
    timeval tv{ms / 1000, (ms % 1000) * 1000};
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
}

void setNoDelay(int fd) {
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one); // small request/reply: no Nagle delay
}

} // namespace

bool writeFrame(int fd, const Strings& items) {
    std::string body;
    putU32(body, static_cast<uint32_t>(items.size()));
    for (const std::string& s : items) {
        putU32(body, static_cast<uint32_t>(s.size()));
        body += s;
    }
    std::string frame;
    putU32(frame, static_cast<uint32_t>(body.size()));
    return sendAll(fd, frame + body);
}

bool readFrame(int fd, Strings& items) {
    char header[4];
    if (!recvAll(fd, header, 4)) return false;
    const uint32_t size = getU32(header);
    if (size < 4 || size > kMaxFrame) return false;
    std::string body(size, '\0');
    if (!recvAll(fd, body.data(), size)) return false;
    const uint32_t count = getU32(body.data());
    items.clear();
    size_t at = 4;
    for (uint32_t i = 0; i < count; ++i) {
        if (at + 4 > size) return false;
        const uint32_t length = getU32(body.data() + at);
        at += 4;
        if (length > size - at) return false;
        items.emplace_back(body, at, length);
        at += length;
    }
    return at == size;
}

// --- Server -------------------------------------------------------------------

bool Server::listen(const std::string& host, uint16_t port, std::string& error) {
    listenFd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    int one = 1;
    ::setsockopt(listenFd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        error = "bad address " + host;
        return false;
    }
    if (::bind(listenFd_, reinterpret_cast<sockaddr*>(&addr), sizeof addr) != 0 || ::listen(listenFd_, 512) != 0) {
        error = "cannot listen on " + host + ":" + std::to_string(port) + ": " + std::strerror(errno);
        ::close(listenFd_);
        listenFd_ = -1;
        return false;
    }
    socklen_t len = sizeof addr;
    ::getsockname(listenFd_, reinterpret_cast<sockaddr*>(&addr), &len);
    port_ = ntohs(addr.sin_port);
    return true;
}

void Server::start(Handler handler) {
    handler_ = std::move(handler);
    acceptThread_ = std::thread([this] {
        while (!stopping_) {
            const int fd = ::accept4(listenFd_, nullptr, nullptr, SOCK_CLOEXEC);
            if (fd < 0) {
                if (errno == EINTR || errno == ECONNABORTED || errno == EMFILE) continue;
                break; // the listening socket was shut down by stop()
            }
            std::lock_guard<std::mutex> lock(mutex_);
            if (stopping_) {
                ::close(fd);
                break;
            }
            connections_.insert(fd);
            std::thread([this, fd] { serve(fd); }).detach();
        }
    });
}

void Server::serve(int fd) {
    setNoDelay(fd);
    Strings request;
    while (readFrame(fd, request) && !request.empty()) {
        const std::string method = request[0];
        request.erase(request.begin());
        const Reply r = handler_(method, request);
        Strings reply = {r.ok ? "ok" : "err"};
        if (r.ok) reply.insert(reply.end(), r.values.begin(), r.values.end());
        else reply.push_back(r.error);
        if (!writeFrame(fd, reply)) break;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    connections_.erase(fd);
    ::close(fd);
    idle_.notify_all();
}

void Server::stop() {
    if (listenFd_ < 0 || stopping_.exchange(true)) return;
    ::shutdown(listenFd_, SHUT_RDWR); // wakes accept()
    if (acceptThread_.joinable()) acceptThread_.join();
    ::close(listenFd_);
    std::unique_lock<std::mutex> lock(mutex_);
    for (int fd : connections_) ::shutdown(fd, SHUT_RDWR); // wakes the connection threads
    idle_.wait(lock, [this] { return connections_.empty(); });
}

// --- Client -------------------------------------------------------------------

void Client::close() {
    if (fd_ >= 0) ::close(fd_);
    fd_ = -1;
}

bool Client::connect(std::string& error) {
    const size_t colon = address_.rfind(':');
    long long port = 0;
    if (colon == std::string::npos || !parseInt(address_.substr(colon + 1), port)) {
        error = "bad address " + address_;
        return false;
    }
    addrinfo hints{}, *found = nullptr;
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (::getaddrinfo(address_.substr(0, colon).c_str(), std::to_string(port).c_str(), &hints, &found) != 0 || !found) {
        error = "cannot resolve " + address_;
        return false;
    }
    fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    int rc = ::connect(fd_, found->ai_addr, found->ai_addrlen);
    ::freeaddrinfo(found);
    if (rc != 0 && errno == EINPROGRESS) { // wait at most timeoutMs_ for the connection
        pollfd p{fd_, POLLOUT, 0};
        int soError = 0;
        socklen_t len = sizeof soError;
        rc = ::poll(&p, 1, timeoutMs_) == 1 && ::getsockopt(fd_, SOL_SOCKET, SO_ERROR, &soError, &len) == 0 && soError == 0 ? 0 : -1;
    }
    if (rc != 0) {
        error = "cannot connect to " + address_;
        close();
        return false;
    }
    ::fcntl(fd_, F_SETFL, ::fcntl(fd_, F_GETFL) & ~O_NONBLOCK);
    setTimeouts(fd_, timeoutMs_);
    setNoDelay(fd_);
    return true;
}

Reply Client::call(const std::string& method, const Strings& args, bool retryOnReuse) {
    Strings request = {method};
    request.insert(request.end(), args.begin(), args.end());
    // A kept-open connection may have been closed by the server (it
    // restarted): one more try on a fresh connection when allowed.
    for (int attempt = 0; attempt < 2; ++attempt) {
        const bool reused = fd_ >= 0;
        std::string error;
        if (!reused && !connect(error)) return {false, true, {}, error};
        Strings reply;
        if (writeFrame(fd_, request) && readFrame(fd_, reply) && !reply.empty()) {
            if (reply[0] == "ok") return Reply::success(Strings(reply.begin() + 1, reply.end()));
            return Reply::failure(reply.size() > 1 ? reply[1] : "error");
        }
        close();
        if (!reused || !retryOnReuse) break;
    }
    return {false, true, {}, "no reply from " + address_};
}

} // namespace kv::rpc
