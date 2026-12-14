// kvnode: one data node.
//
//   kvnode --id n1 --port 8001 [--peers 127.0.0.1:8002,...] [--lb 127.0.0.1:8000]
//          [--mode full|dynamic] [--replicas 1] [--host 127.0.0.1]
//          [--fanout 2] [--rounds 3] [--gossip-ms 100] [--sync-ms 1000] [--heartbeat-ms 250]
#include <condition_variable>
#include <cstdio>
#include <ctime>
#include <map>
#include <mutex>
#include <thread>

#include "node.h"
#include "options.h"

namespace {

void say(const std::string& line) {
    const std::time_t now = std::time(nullptr);
    char at[16];
    std::strftime(at, sizeof at, "%H:%M:%S", std::localtime(&now));
    std::fprintf(stderr, "[%s] %s\n", at, line.c_str());
}

class PeerWatch {
public:
    PeerWatch(std::string id, std::vector<std::string> peers) : id_(std::move(id)), peers_(std::move(peers)) {
        thread_ = std::thread([this] { run(); });
    }
    ~PeerWatch() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        wake_.notify_all();
        thread_.join();
    }

private:
    void run() {
        std::vector<kv::rpc::Client> clients;
        for (const std::string& p : peers_) clients.emplace_back(p, 300);
        std::vector<std::string> ids(peers_.size());
        bool first = true;
        std::unique_lock<std::mutex> lock(mutex_);
        do {
            lock.unlock();
            bool changed = false;
            for (size_t i = 0; i < peers_.size(); ++i) {
                const kv::rpc::Reply r = clients[i].call("ping");
                const std::string id = r.ok && !r.values.empty() ? r.values[0] : "";
                if (id == ids[i]) continue;
                changed = true;
                if (!first && !ids[i].empty()) say("peer " + ids[i] + " (" + peers_[i] + ") disconnected");
                if (!first && !id.empty()) say("peer " + id + " (" + peers_[i] + ") connected");
                ids[i] = id;
            }
            if (first || changed) {
                std::string up, down;
                size_t count = 0;
                for (size_t i = 0; i < peers_.size(); ++i) {
                    std::string& list = ids[i].empty() ? down : up;
                    list += (list.empty() ? "" : ", ") + (ids[i].empty() ? peers_[i] : ids[i] + " (" + peers_[i] + ")");
                    count += !ids[i].empty();
                }
                say("connected to " + std::to_string(count) + " of " + std::to_string(peers_.size()) + " peers" +
                    (up.empty() ? "" : ": " + up) + (down.empty() ? "" : "; not reachable: " + down));
                std::map<std::string, std::vector<std::string>> users = {{id_, {"this node"}}};
                for (size_t i = 0; i < peers_.size(); ++i) {
                    if (!ids[i].empty()) users[ids[i]].push_back(peers_[i]);
                }
                for (const auto& [id, who] : users) {
                    if (who.size() < 2) continue;
                    std::string list;
                    for (const std::string& w : who) list += (list.empty() ? "" : ", ") + w;
                    say("ERROR: id " + id + " is used by " + list + ": give every node its own --id");
                }
            }
            first = false;
            lock.lock();
        } while (!wake_.wait_for(lock, std::chrono::seconds(1), [this] { return stopping_; }));
    }

    const std::string id_;
    const std::vector<std::string> peers_;
    std::mutex mutex_;
    bool stopping_ = false;
    std::condition_variable wake_;
    std::thread thread_;
};

} // namespace

int main(int argc, char** argv) {
    kv::blockStopSignals();
    const kv::Options o(argc, argv, 1);
    kv::NodeConfig c;
    c.id = o.text("--id", "n1");
    c.host = o.text("--host", "127.0.0.1");
    c.port = static_cast<uint16_t>(o.number("--port", 8001));
    c.lb = o.text("--lb", o.text("--coord"));
    const auto replicas = o.number("--replicas", 1);
    if (replicas < 0 || replicas >= kv::kTotalSlots) {
        std::fprintf(stderr, "kvnode: invalid --replicas\n");
        return 2;
    }
    c.replicas = static_cast<int>(replicas);
    c.fanout = static_cast<int>(o.number("--fanout", 2));
    c.rounds = static_cast<int>(o.number("--rounds", 3));
    c.gossipMs = static_cast<int>(o.number("--gossip-ms", 100));
    c.syncMs = static_cast<int>(o.number("--sync-ms", 1000));
    c.heartbeatMs = static_cast<int>(o.number("--heartbeat-ms", 250));
    const std::string modeStr = o.text("--mode", "full");
    if (!kv::parseMode(modeStr, c.mode) || !o.positional().empty()) {
        std::fprintf(stderr,
                     "usage: kvnode --id ID --port PORT [--peers HOST:PORT,...] [--lb HOST:PORT]\n"
                     "              [--mode full|dynamic] [--replicas N] [--host H]\n"
                     "              [--fanout N] [--rounds N] [--gossip-ms MS] [--sync-ms MS] [--heartbeat-ms MS]\n");
        return 2;
    }
    if (c.mode == kv::ClusterMode::Dynamic && c.lb.empty()) {
        std::fprintf(stderr, "kvnode: --lb HOST:PORT is required in dynamic mode\n");
        return 2;
    }
    const std::string self = c.host + ":" + std::to_string(c.port);
    for (const std::string& p : kv::split(o.text("--peers"), ',')) {
        if (p != self) c.peers.push_back(p);
    }

    if (c.mode == kv::ClusterMode::Full) {
        for (const std::string& p : c.peers) {
            const kv::rpc::Reply r = kv::rpc::Client(p, 300).call("ping");
            if (r.ok && !r.values.empty() && r.values[0] == c.id) {
                std::fprintf(stderr, "kvnode: id %s is already used by %s: give every node its own --id\n",
                             c.id.c_str(), p.c_str());
                return 1;
            }
        }
    }

    kv::Node node(c);
    std::string error;
    if (!node.listen(error)) {
        std::fprintf(stderr, "kvnode: %s\n", error.c_str());
        return 1;
    }
    say("node " + c.id + " listening on " + self + " (mode=" + modeStr + ", incarnation=" +
        std::to_string(node.incarnation()) + ")");
    node.start();
    if (c.mode == kv::ClusterMode::Full) {
        PeerWatch watch(c.id, c.peers);
        kv::waitForStopSignal();
    } else {
        kv::waitForStopSignal();
    }
    node.stop();
    return 0;
}
