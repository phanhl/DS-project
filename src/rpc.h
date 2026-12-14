#pragma once
// A small RPC layer over TCP.
//
// A call sends the method name and its arguments, all strings; the reply is
// a status and a list of strings. On the wire both are one frame:
//
//   u32 frame length | u32 count | count x (u32 length | bytes)     (big-endian)
//
// request = [method, arg...], reply = ["ok", value...] or ["err", message].
// A connection carries any number of calls, one after the other.

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace kv::rpc {

using Strings = std::vector<std::string>;

struct Reply {
    bool ok = false;
    bool ioError = false; // the node could not be reached or did not answer
    Strings values;       // when ok
    std::string error;    // when not ok
    static Reply success(Strings values = {}) { return {true, false, std::move(values), ""}; }
    static Reply failure(std::string message) { return {false, false, {}, std::move(message)}; }
};

bool writeFrame(int fd, const Strings& items);
bool readFrame(int fd, Strings& items);

// Thread-per-connection server. The handler runs on connection threads, so
// it must be thread-safe.
class Server {
public:
    using Handler = std::function<Reply(const std::string& method, const Strings& args)>;
    ~Server() { stop(); }
    bool listen(const std::string& host, uint16_t port, std::string& error); // port 0 = any free port
    uint16_t port() const { return port_; }
    void start(Handler handler);
    void stop(); // closes every connection and waits for its thread

private:
    void serve(int fd);

    Handler handler_;
    int listenFd_ = -1;
    uint16_t port_ = 0;
    std::thread acceptThread_;
    std::atomic<bool> stopping_{false};
    std::mutex mutex_;
    std::condition_variable idle_;
    std::set<int> connections_;
};

// One connection to one server, opened on first use and reopened after an
// error. Not thread-safe: use one Client per thread.
class Client {
public:
    explicit Client(std::string address = "", int timeoutMs = 2000) : address_(std::move(address)), timeoutMs_(timeoutMs) {}
    ~Client() { close(); }
    Client(Client&& o) noexcept : address_(std::move(o.address_)), timeoutMs_(o.timeoutMs_), fd_(o.fd_) { o.fd_ = -1; }
    Client& operator=(Client&&) = delete;
    Client(const Client&) = delete;

    Reply call(const std::string& method, const Strings& args = {}, bool retryOnReuse = true);
    const std::string& address() const { return address_; }
    void setTimeoutMs(int ms) { timeoutMs_ = ms; }
    void close();

private:
    bool connect(std::string& error);

    std::string address_; // host:port
    int timeoutMs_;
    int fd_ = -1;
};

} // namespace kv::rpc
