#pragma once
// The load balancer: the one address clients use.
//
// In ClusterMode::Full, it maintains a static node list and forwards get/put/delete
// in round-robin order with periodic ping health checks.
// In ClusterMode::Dynamic, it hosts the Coordinator and forwards client requests
// round-robin to READY nodes, handling non-idempotent write errors safely.

#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common.h"
#include "coordinator.h"
#include "rpc.h"

namespace kv {

class LoadBalancer {
public:
    LoadBalancer(std::vector<std::string> nodes, int checkMs = 500, int timeoutMs = 1000, bool log = false);
    LoadBalancer(CoordinatorConfig coordConfig, std::vector<std::string> seedNodes = {});
    ~LoadBalancer() { stop(); }

    bool listen(const std::string& host, uint16_t port, std::string& error);
    void start();
    void stop();
    uint16_t port() const { return server_.port(); }
    Coordinator* coordinator() { return coord_.get(); }

private:
    rpc::Reply handle(const std::string& method, const rpc::Strings& args);
    rpc::Reply forwardFull(const std::string& method, const rpc::Strings& args);
    rpc::Reply forwardDynamic(const std::string& method, const rpc::Strings& args);
    void mark(size_t node, bool up, const std::string& id = "");
    std::string name(size_t node) const;
    void healthLoop();

    ClusterMode mode_ = ClusterMode::Full;
    std::vector<std::string> nodes_;
    rpc::Server server_;
    std::mutex mutex_; // guards up_, ids_, next_, stopping_
    std::vector<bool> up_;
    std::vector<std::string> ids_;
    size_t next_ = 0;
    bool stopping_ = false;
    std::condition_variable wake_;
    std::thread health_;
    int checkMs_ = 500;
    int timeoutMs_ = 1000;
    bool log_ = false;

    std::unique_ptr<Coordinator> coord_;
};

} // namespace kv
