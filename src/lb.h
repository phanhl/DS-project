#pragma once
// The load balancer: the one address clients use.
//
// The coordinator tracks slot ownership and leases. Requests are distributed
// round-robin among READY nodes.

#include <mutex>
#include <string>
#include <vector>

#include "common.h"
#include "coordinator.h"
#include "rpc.h"

namespace kv {

class LoadBalancer {
public:
    explicit LoadBalancer(CoordinatorConfig config);
    ~LoadBalancer() { stop(); }

    bool listen(const std::string& host, uint16_t port, std::string& error);
    void start();
    void stop();
    uint16_t port() const { return server_.port(); }
    Coordinator* coordinator() { return &coord_; }

private:
    rpc::Reply handle(const std::string& method, const rpc::Strings& args);
    rpc::Reply forward(const std::string& method, const rpc::Strings& args);

    rpc::Server server_;
    std::mutex mutex_;
    size_t next_ = 0;
    int timeoutMs_;
    Coordinator coord_;
};

} // namespace kv
