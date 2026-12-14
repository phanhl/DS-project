#include "lb.h"

#include <cstdio>
#include <map>
#include <tuple>

namespace kv {

LoadBalancer::LoadBalancer(std::vector<std::string> nodes, int checkMs, int timeoutMs, bool log)
    : mode_(ClusterMode::Full), nodes_(std::move(nodes)), up_(nodes_.size(), true), ids_(nodes_.size()),
      checkMs_(checkMs), timeoutMs_(timeoutMs), log_(log) {}

LoadBalancer::LoadBalancer(CoordinatorConfig coordConfig, std::vector<std::string> seedNodes)
    : mode_(ClusterMode::Dynamic), nodes_(std::move(seedNodes)), checkMs_(coordConfig.checkMs),
      timeoutMs_(coordConfig.timeoutMs), log_(coordConfig.log),
      coord_(std::make_unique<Coordinator>(std::move(coordConfig))) {}

bool LoadBalancer::listen(const std::string& host, uint16_t port, std::string& error) {
    if (mode_ == ClusterMode::Dynamic && coord_) {
        if (!coord_->init(error)) {
            if (!coord_->isMetadataBlocked()) return false;
            if (log_) std::fprintf(stderr, "lb: %s\n", error.c_str());
            // Still listen if metadata blocked so status/errors are observable, unless caller wants error?
            // Wait: spec says "Nếu mất metadata thì dừng cấp quyền và yêu cầu phục hồi."
            // Listening and returning COORDINATOR_METADATA_ERROR lets clients/tests observe blocked state!
        }
    }
    return server_.listen(host, port, error);
}

void LoadBalancer::start() {
    server_.start([this](const std::string& method, const rpc::Strings& args) { return handle(method, args); });
    if (mode_ == ClusterMode::Dynamic) {
        coord_->start();
    } else {
        health_ = std::thread([this] { healthLoop(); });
    }
}

void LoadBalancer::stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    wake_.notify_all();
    if (health_.joinable()) health_.join();
    if (coord_) coord_->stop();
    server_.stop();
}

void LoadBalancer::mark(size_t node, bool up, const std::string& id) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!id.empty()) ids_[node] = id;
    if (up_[node] == up) return;
    up_[node] = up;
    if (log_) std::fprintf(stderr, "lb: node %s %s\n", name(node).c_str(), up ? "is back up" : "is DOWN (no answer)");
}

std::string LoadBalancer::name(size_t node) const {
    return ids_[node].empty() ? nodes_[node] : ids_[node] + " (" + nodes_[node] + ")";
}

rpc::Reply LoadBalancer::handle(const std::string& method, const rpc::Strings& args) {
    if (mode_ == ClusterMode::Dynamic) {
        if (method == "get" || method == "put" || method == "delete") return forwardDynamic(method, args);
        return coord_->handle(method, args);
    }
    if (method == "get" || method == "put" || method == "delete") return forwardFull(method, args);
    if (method == "nodes") {
        std::lock_guard<std::mutex> lock(mutex_);
        rpc::Strings out;
        for (size_t i = 0; i < nodes_.size(); ++i) out.insert(out.end(), {nodes_[i], up_[i] ? "1" : "0"});
        return rpc::Reply::success(out);
    }
    return rpc::Reply::failure("unknown method: " + method);
}

rpc::Reply LoadBalancer::forwardFull(const std::string& method, const rpc::Strings& args) {
    std::vector<size_t> order;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const size_t start = next_++ % nodes_.size();
        for (int pass = 0; pass < 2; ++pass) {
            for (size_t i = 0; i < nodes_.size(); ++i) {
                const size_t n = (start + i) % nodes_.size();
                if (up_[n] == (pass == 0)) order.push_back(n);
            }
        }
    }
    thread_local std::map<std::pair<const LoadBalancer*, std::string>, rpc::Client> clients;
    for (size_t n : order) {
        auto it = clients.find({this, nodes_[n]});
        if (it == clients.end()) {
            it = clients.emplace(std::make_pair(this, nodes_[n]), rpc::Client(nodes_[n], timeoutMs_)).first;
        }
        rpc::Reply reply = it->second.call(method, args);
        if (!reply.ioError) return reply;
        mark(n, false);
    }
    return rpc::Reply::failure("no data node is reachable");
}

rpc::Reply LoadBalancer::forwardDynamic(const std::string& method, const rpc::Strings& args) {
    if (coord_->isMetadataBlocked()) return rpc::Reply::failure("COORDINATOR_METADATA_ERROR");
    const std::vector<ReadyEndpoint> eps = coord_->readyEndpoints();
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

        coord_->reportIoFailure(ep.id, ep.incarnation);
        // If write failed after connecting/sending ("no reply from ..."), outcome is unknown!
        // If connect() itself failed ("cannot connect to ..."), nothing was sent so trying next is safe.
        if (isWrite && reply.error.rfind("cannot connect to ", 0) != 0) {
            return rpc::Reply::failure("WRITE_OUTCOME_UNKNOWN");
        }
    }
    return rpc::Reply::failure("no data node is reachable");
}

void LoadBalancer::healthLoop() {
    std::vector<rpc::Client> clients;
    for (const std::string& n : nodes_) clients.emplace_back(n, timeoutMs_);
    std::vector<bool> shown;
    std::unique_lock<std::mutex> lock(mutex_);
    do {
        lock.unlock();
        for (size_t i = 0; i < clients.size(); ++i) {
            const rpc::Reply r = clients[i].call("ping");
            mark(i, r.ok, r.ok && !r.values.empty() ? r.values[0] : "");
        }
        lock.lock();
        if (log_ && up_ != shown) {
            shown = up_;
            std::string up, down;
            size_t count = 0;
            for (size_t i = 0; i < nodes_.size(); ++i) {
                std::string& list = up_[i] ? up : down;
                list += (list.empty() ? "" : ", ") + name(i);
                count += up_[i];
            }
            std::fprintf(stderr, "lb: %zu of %zu nodes up%s%s%s\n", count, nodes_.size(), up.empty() ? "" : ": ", up.c_str(),
                         down.empty() ? "" : ("; down: " + down).c_str());
        }
    } while (!wake_.wait_for(lock, std::chrono::milliseconds(checkMs_), [this] { return stopping_; }));
}

} // namespace kv
