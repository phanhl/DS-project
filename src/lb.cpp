#include "lb.h"

#include <map>
#include <tuple>

namespace kv {

LoadBalancer::LoadBalancer(CoordinatorConfig config)
    : timeoutMs_(config.timeoutMs), coord_(std::move(config)) {}

bool LoadBalancer::listen(const std::string& host, uint16_t port, std::string& error) {
    // Keep blocked status observable for embedded callers.
    if (!coord_.init(error) && !coord_.isMetadataBlocked()) return false;
    return server_.listen(host, port, error);
}

void LoadBalancer::start() {
    server_.start([this](const std::string& method, const rpc::Strings& args) { return handle(method, args); });
    coord_.start();
}

void LoadBalancer::stop() {
    coord_.stop();
    server_.stop();
}

rpc::Reply LoadBalancer::handle(const std::string& method, const rpc::Strings& args) {
    if (method == "get" || method == "put" || method == "delete") return forward(method, args);
    return coord_.handle(method, args);
}

rpc::Reply LoadBalancer::forward(const std::string& method, const rpc::Strings& args) {
    if (coord_.isMetadataBlocked()) return rpc::Reply::failure("COORDINATOR_METADATA_ERROR");
    const std::vector<ReadyEndpoint> eps = coord_.readyEndpoints();
    if (eps.empty()) return rpc::Reply::failure("no ready data node");

    size_t start = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        start = next_++ % eps.size();
    }

    const bool isWrite = (method == "put" || method == "delete");
    // Keyed by (LB, addr, incarnation) so connections never reuse an old process incarnation.
    thread_local std::map<std::tuple<const LoadBalancer*, std::string, uint64_t>, rpc::Client> clients;

    for (size_t i = 0; i < eps.size(); ++i) {
        const ReadyEndpoint& ep = eps[(start + i) % eps.size()];
        // Close any cached client for the same address with an older incarnation.
        for (auto it = clients.begin(); it != clients.end();) {
            if (std::get<0>(it->first) == this && std::get<1>(it->first) == ep.address &&
                std::get<2>(it->first) != ep.incarnation) {
                it = clients.erase(it);
            } else {
                ++it;
            }
        }
        const auto key = std::make_tuple(this, ep.address, ep.incarnation);
        auto it = clients.find(key);
        if (it == clients.end()) {
            it = clients.emplace(key, rpc::Client(ep.address, timeoutMs_)).first;
        }
        const rpc::Reply reply = it->second.call(method, args, !isWrite);
        if (!reply.ioError) return reply;

        coord_.reportIoFailure(ep.id, ep.incarnation);
        // If write failed after connecting/sending ("no reply from ..."), outcome is unknown!
        // If connect() itself failed ("cannot connect to ..."), nothing was sent so trying next is safe.
        if (isWrite && reply.error.rfind("cannot connect to ", 0) != 0) {
            return rpc::Reply::failure("WRITE_OUTCOME_UNKNOWN");
        }
    }
    return rpc::Reply::failure("no data node is reachable");
}

} // namespace kv
