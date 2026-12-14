// Tests: ./build/kv_tests [name-prefix]
//
// A tiny runner: TEST(name) registers a function, CHECK records a failure
// and goes on. The cluster tests run real nodes and a load balancer inside
// this process, each on a free port, talking RPC over localhost.

#include <atomic>
#include <filesystem>
#include <fstream>
#include <map>
#include <sys/socket.h>
#include <unistd.h>

#include <cstdio>
#include <functional>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "lb.h"
#include "node.h"
#include "slot_map.h"

using namespace kv;

namespace {

struct Test {
    const char* name;
    void (*fn)();
};
std::vector<Test>& tests() {
    static std::vector<Test> all;
    return all;
}
int failures = 0;

#define TEST(name)                                                         \
    void name();                                                           \
    const bool name##_registered = (tests().push_back({#name, name}), true); \
    void name()
#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            ++failures;                                                      \
            std::printf("    FAILED %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        }                                                                    \
    } while (0)

bool waitFor(const std::function<bool()>& condition, int timeoutMs = 5000) {
    for (const int64_t end = steadyMs() + timeoutMs; steadyMs() < end; sleepMs(20)) {
        if (condition()) return true;
    }
    return condition();
}

// N nodes + a load balancer on free ports.
class Cluster {
public:
    // extraPeers: addresses every node also gossips with (e.g. a peer that never answers).
    explicit Cluster(int n = 5, NodeConfig base = {}, std::vector<std::string> extraPeers = {})
        : base_(std::move(base)), extraPeers_(std::move(extraPeers)) {
        for (int i = 0; i < n; ++i) nodes_.push_back(makeNode(i, 0));
        for (auto& node : nodes_) addrs_.push_back(node->address());
        for (int i = 0; i < n; ++i) startNode(i);
        lb_ = std::make_unique<LoadBalancer>(addrs_, 100);
        std::string error;
        CHECK(lb_->listen("127.0.0.1", 0, error));
        lb_->start();
        lbAddr_ = "127.0.0.1:" + std::to_string(lb_->port());
    }

    rpc::Reply lb(const std::string& method, const rpc::Strings& args = {}) { return rpc::Client(lbAddr_).call(method, args); }
    rpc::Reply node(size_t i, const std::string& method, const rpc::Strings& args = {}) {
        return rpc::Client(addrs_[i]).call(method, args);
    }
    bool has(size_t i, const std::string& key, const std::string& value) {
        const rpc::Reply r = node(i, "get", {key});
        return r.ok && r.values[0] == "1" && r.values[1] == value;
    }
    bool everywhere(const std::string& key, const std::string& value, size_t count = 0) {
        for (size_t i = 0; i < (count ? count : addrs_.size()); ++i) {
            if (!has(i, key, value)) return false;
        }
        return true;
    }
    bool converged() {
        std::set<std::string> digests;
        for (size_t i = 0; i < addrs_.size(); ++i) {
            const rpc::Reply r = node(i, "stats");
            if (!r.ok) return false;
            digests.insert(r.values[3]);
        }
        return digests.size() == 1;
    }
    void stopNode(size_t i) { nodes_[i]->stop(); }
    void restartNode(size_t i) { // a fresh, empty node on the same port
        nodes_[i] = makeNode(static_cast<int>(i), nodes_[i]->port());
        startNode(static_cast<int>(i));
    }
    size_t size() const { return addrs_.size(); }

private:
    std::unique_ptr<Node> makeNode(int i, uint16_t port) {
        NodeConfig c = base_;
        c.id = "n" + std::to_string(i + 1);
        c.port = port;
        auto node = std::make_unique<Node>(c);
        std::string error;
        CHECK(node->listen(error));
        return node;
    }
    void startNode(int i) {
        std::vector<std::string> peers = extraPeers_;
        for (size_t j = 0; j < addrs_.size(); ++j) {
            if (static_cast<int>(j) != i) peers.push_back(addrs_[j]);
        }
        nodes_[static_cast<size_t>(i)]->setPeers(peers);
        nodes_[static_cast<size_t>(i)]->start();
    }

    NodeConfig base_;
    std::vector<std::string> extraPeers_;
    std::vector<std::unique_ptr<Node>> nodes_;
    std::vector<std::string> addrs_;
    std::unique_ptr<LoadBalancer> lb_;
    std::string lbAddr_;
};

Entry entry(const std::string& value, uint64_t ts, const std::string& origin, bool deleted = false) {
    Entry e;
    e.value = value;
    e.ts = ts;
    e.origin = origin;
    e.deleted = deleted;
    return e;
}

NodeConfig config(int rounds, int gossipMs, int syncMs) {
    NodeConfig c;
    c.rounds = rounds;
    c.gossipMs = gossipMs;
    c.syncMs = syncMs;
    return c;
}

// --- units ------------------------------------------------------------------------

TEST(fnv1a_reference_values) {
    CHECK(fnv1a("") == 0xcbf29ce484222325ULL);
    CHECK(fnv1a("a") == 0xaf63dc4c8601ec8cULL);
    CHECK(hex64(255) == "00000000000000ff");
}

TEST(bucket_in_range) {
    for (int i = 0; i < 1000; ++i) {
        const int b = bucketOf("key:" + std::to_string(i));
        CHECK(b >= 0 && b < kBuckets);
    }
}

TEST(rpc_frame_round_trip) {
    int fds[2];
    CHECK(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
    const rpc::Strings sent = {"put", "", std::string("a\0b", 3), std::string(1 << 20, 'x')};
    std::thread writer([&] { CHECK(rpc::writeFrame(fds[1], sent)); }); // bigger than the socket buffer
    rpc::Strings got;
    CHECK(rpc::readFrame(fds[0], got));
    writer.join();
    CHECK(got == sent);
    ::close(fds[0]);
    ::close(fds[1]);
}

TEST(entry_wire_round_trip) {
    rpc::Strings wire;
    appendEntry(wire, "k", entry("v", 1733000000123ULL, "n1"));
    appendEntry(wire, "gone", entry("", 5, "n2", true));
    std::string key;
    Entry e;
    CHECK(readEntry(wire, 0, key, e) && key == "k" && e.value == "v" && e.ts == 1733000000123ULL && e.origin == "n1" && !e.deleted);
    CHECK(readEntry(wire, kEntryFields, key, e) && key == "gone" && e.deleted);
    CHECK(!readEntry(wire, 2 * kEntryFields, key, e));
}

TEST(last_writer_wins_order) {
    Node n(NodeConfig{});
    CHECK(n.apply("k", entry("old", 10, "n2")));
    CHECK(n.apply("k", entry("new", 11, "n1")));
    CHECK(!n.apply("k", entry("late", 10, "n9"))); // older: ignored
    CHECK(n.apply("k", entry("tie", 11, "n2")));   // same timestamp: the higher node id wins
    std::string v;
    CHECK(n.get("k", v) && v == "tie");
}

TEST(digest_independent_of_arrival_order) {
    Node a(NodeConfig{}), b(NodeConfig{});
    const std::vector<std::pair<std::string, Entry>> updates = {
        {"x", entry("1", 1, "n1")}, {"y", entry("2", 2, "n1")}, {"x", entry("3", 3, "n2")}};
    for (const auto& [k, e] : updates) a.apply(k, e);
    for (auto it = updates.rbegin(); it != updates.rend(); ++it) b.apply(it->first, it->second);
    CHECK(a.digestHash() == b.digestHash());
}

TEST(clock_moves_past_seen_timestamps) {
    Node n(NodeConfig{});
    n.apply("k", entry("peer", static_cast<uint64_t>(wallMs()) + 60000, "n2")); // a peer with a fast clock
    n.write("k", "mine", false); // happened after: must still win
    std::string v;
    CHECK(n.get("k", v) && v == "mine");
}

// --- cluster ----------------------------------------------------------------------

TEST(put_get_delete_through_lb) {
    Cluster c;
    CHECK(c.lb("put", {"user:1", "alice"}).ok);
    CHECK(waitFor([&] { return c.everywhere("user:1", "alice"); }));
    const rpc::Reply r = c.lb("get", {"user:1"});
    CHECK(r.ok && r.values[0] == "1" && r.values[1] == "alice");
    CHECK(c.lb("delete", {"user:1"}).ok);
    CHECK(waitFor([&] {
        for (size_t i = 0; i < c.size(); ++i) {
            if (c.node(i, "get", {"user:1"}).values[0] != "0") return false;
        }
        return true;
    }));
}

TEST(lb_spreads_requests_over_nodes) {
    Cluster c;
    std::set<std::string> served;
    for (int i = 0; i < 10; ++i) served.insert(c.lb("put", {"k" + std::to_string(i), "v"}).values.at(0));
    CHECK(served == std::set<std::string>({"n1", "n2", "n3", "n4", "n5"}));
}

TEST(write_reaches_every_node_by_gossip) {
    Cluster c(5, config(3, 100, 0)); // anti-entropy off: gossip only
    CHECK(c.node(0, "put", {"k", "v"}).ok);
    CHECK(waitFor([&] { return c.everywhere("k", "v"); }, 3000));
}

TEST(reads_can_be_stale) {
    // Weak consistency: right after a write, the other nodes may not have it yet.
    Cluster c(5, config(3, 1000, 0));
    CHECK(c.node(0, "put", {"k", "v"}).ok);
    CHECK(!c.everywhere("k", "v"));
    CHECK(waitFor([&] { return c.everywhere("k", "v"); }, 5000));
}

TEST(concurrent_writes_converge_to_one_value) {
    Cluster c;
    for (size_t i = 0; i < c.size(); ++i) c.node(i, "put", {"k", "from-" + std::to_string(i)});
    CHECK(waitFor([&] { return c.converged(); }));
    std::set<std::string> values;
    for (size_t i = 0; i < c.size(); ++i) values.insert(c.node(i, "get", {"k"}).values.at(1));
    CHECK(values.size() == 1);
}

TEST(delete_wins_over_older_put) {
    Cluster c;
    c.node(0, "put", {"k", "v"});
    CHECK(waitFor([&] { return c.converged(); }));
    c.node(1, "delete", {"k"});
    CHECK(waitFor([&] { return c.converged(); }));
    for (size_t i = 0; i < c.size(); ++i) CHECK(c.node(i, "get", {"k"}).values.at(0) == "0");
}

TEST(lb_skips_a_dead_node) {
    Cluster c;
    c.stopNode(2);
    for (int i = 0; i < 20; ++i) { // no request fails, none is served by n3
        const rpc::Reply r = c.lb("put", {"k" + std::to_string(i), "v"});
        CHECK(r.ok && r.values.at(0) != "n3");
    }
    CHECK(waitFor([&] { // "nodes" = address, up (1/0), address, up, ...
        const rpc::Reply r = c.lb("nodes");
        std::string ups;
        for (size_t i = 1; r.ok && i < r.values.size(); i += 2) ups += r.values[i];
        return ups == "11011";
    }));
}

TEST(restarted_node_catches_up_by_anti_entropy) {
    Cluster c(5, config(0, 100, 200)); // no gossip: only anti-entropy
    for (int i = 0; i < 300; ++i) c.lb("put", {"k" + std::to_string(i), "v" + std::to_string(i)});
    CHECK(waitFor([&] { return c.converged(); }, 10000));
    c.stopNode(4);
    c.lb("put", {"while-down", "x"});
    c.restartNode(4);
    CHECK(waitFor([&] { return c.converged(); }, 10000));
    CHECK(c.node(4, "stats").values.at(1) == "301");
}

TEST(dead_peer_does_not_stop_gossip) {
    Cluster c(5, config(3, 100, 0));
    c.stopNode(4); // gossip to it fails, the others still get the update
    c.node(0, "put", {"k", "v"});
    CHECK(waitFor([&] { return c.everywhere("k", "v", 4); }, 3000));
}

// A frozen peer (SIGSTOP) accepts connections but never answers, so every
// call to it waits for the timeout. Gossip must leave it out, or spreading
// slows to about a second per write.
TEST(frozen_peer_does_not_slow_gossip) {
    rpc::Server silent; // listens, never accepts: connect works, no reply ever comes
    std::string error;
    CHECK(silent.listen("127.0.0.1", 0, error));
    Cluster c(5, config(3, 100, 0), {"127.0.0.1:" + std::to_string(silent.port())});
    const int64_t start = steadyMs();
    for (int i = 0; i < 10; ++i) {
        const std::string key = "k" + std::to_string(i);
        c.node(static_cast<size_t>(i) % c.size(), "put", {key, "v"});
        CHECK(waitFor([&] { return c.everywhere(key, "v"); }, 3000));
    }
    const int64_t elapsed = steadyMs() - start;
    std::printf("(10 writes spread in %lld ms) ", static_cast<long long>(elapsed));
    CHECK(elapsed < 5000); // about 10 x 1 s or more without the skip
}

TEST(rpc_errors_are_reported) {
    Cluster c(5);
    CHECK(!c.node(0, "nosuchmethod").ok);
    CHECK(!c.node(0, "put", {"only-key"}).ok);
    const rpc::Reply r = rpc::Client("127.0.0.1:1", 200).call("ping"); // nobody listens there
    CHECK(!r.ok && r.ioError);
}

// --- dynamic sharding tests -------------------------------------------

class DynamicCluster {
public:
    explicit DynamicCluster(int n = 5, CoordinatorConfig cc = {}, NodeConfig nc = {}) : cc_(cc), nc_(nc) {
        if (cc_.expectedInitialNodes == 0) cc_.expectedInitialNodes = static_cast<size_t>(n);
        if (cc_.checkMs == 500) cc_.checkMs = 60;
        if (cc_.leaseMs == 2500) cc_.leaseMs = 900;
        if (cc_.clockMarginMs == 500) cc_.clockMarginMs = 200;
        if (cc_.rebalanceDelayMs == 5000) cc_.rebalanceDelayMs = 400;
        if (cc_.migrationBatchSlots == 512) cc_.migrationBatchSlots = 2048;

        lb_ = std::make_unique<LoadBalancer>(cc_);
        std::string err;
        CHECK(lb_->listen("127.0.0.1", 0, err));
        lb_->start();
        lbAddr_ = "127.0.0.1:" + std::to_string(lb_->port());

        for (int i = 0; i < n; ++i) addNode(i + 1, 0);
        CHECK(waitFor([&] { return allReady(static_cast<size_t>(n)); }, 8000));
    }

    ~DynamicCluster() {
        for (auto& [_, p] : nodes_) {
            if (p) p->stop();
        }
        if (lb_) lb_->stop();
    }

    std::unique_ptr<Node> makeNode(int idx, uint16_t port) {
        NodeConfig c = nc_;
        c.id = "n" + std::to_string(idx);
        c.mode = ClusterMode::Dynamic;
        c.lb = lbAddr_;
        c.port = port;
        if (c.heartbeatMs == 250) c.heartbeatMs = 60;
        if (c.gossipMs == 100) c.gossipMs = 30;
        if (c.syncMs == 1000 && nc_.syncMs == 1000) c.syncMs = 150;
        auto node = std::make_unique<Node>(c);
        std::string err;
        CHECK(node->listen(err));
        return node;
    }

    void addNode(int idx, uint16_t port = 0) {
        auto node = makeNode(idx, port);
        addrs_[idx] = node->address();
        ports_[idx] = node->port();
        nodes_[idx] = std::move(node);
        nodes_[idx]->start();
    }

    void stopNode(int idx) {
        if (nodes_.count(idx) && nodes_[idx]) {
            nodes_[idx]->stop();
            nodes_[idx].reset();
        }
    }

    void restartNode(int idx) {
        stopNode(idx);
        addNode(idx, ports_[idx]);
    }

    void restartLb(CoordinatorConfig overrideCc = {}) {
        uint16_t oldPort = lb_->port();
        lb_->stop();
        CoordinatorConfig c = overrideCc.metaFile.empty() ? cc_ : overrideCc;
        lb_ = std::make_unique<LoadBalancer>(c);
        std::string err;
        CHECK(lb_->listen("127.0.0.1", oldPort, err));
        lb_->start();
        lbAddr_ = "127.0.0.1:" + std::to_string(lb_->port());
    }

    bool allReady(size_t want) {
        const rpc::Reply r = lb("cluster-status");
        if (!r.ok || r.values.size() < 4) return false;
        size_t ready = 0;
        for (size_t i = 4; i + 6 < r.values.size(); i += 7) {
            if (r.values[i + 3] == "READY") ++ready;
        }
        return ready >= want && r.values[1] != "0";
    }

    bool converged() {
        const rpc::Reply cs = lb("cluster-status");
        if (!cs.ok || cs.values.size() < 4 || cs.values[0] != "OK") return false;
        const rpc::Reply ts = lb("transfer-status");
        if (!ts.ok || ts.values[0] != "IDLE") return false;
        const SlotMap m = lb_->coordinator()->currentMap();
        if (m.mapVersion == 0) return false;
        std::map<std::pair<std::string, std::string>, std::vector<int>> pairs;
        for (int s = 0; s < kTotalSlots; ++s) {
            const SlotInfo& si = m.at(s);
            if (si.state == SlotState::Unavailable) return false;
            for (const auto& id : si.replicas) pairs[{si.primary, id}].push_back(s);
        }
        for (const auto& [pr, slots] : pairs) {
            const std::string pAddr = m.addressOf(pr.first);
            const std::string rAddr = m.addressOf(pr.second);
            const std::string range = encodeSlotRanges(slots);
            const rpc::Reply dp = rpc::Client(pAddr, 1000).call("slot-digests", {range});
            const rpc::Reply dr = rpc::Client(rAddr, 1000).call("slot-digests", {range});
            if (!dp.ok || !dr.ok || dp.values[0] != std::to_string(m.mapVersion) ||
                dr.values[0] != std::to_string(m.mapVersion) || dp.values[1] != dr.values[1]) {
                return false;
            }
        }
        return true;
    }

    rpc::Reply lb(const std::string& method, const rpc::Strings& args = {}) {
        return rpc::Client(lbAddr_, 2000).call(method, args);
    }
    rpc::Reply node(int idx, const std::string& method, const rpc::Strings& args = {}) {
        return rpc::Client(addrs_.at(idx), 2000).call(method, args);
    }
    Node* ptr(int idx) { return nodes_.count(idx) ? nodes_.at(idx).get() : nullptr; }
    Coordinator* coord() { return lb_->coordinator(); }
    const std::string& lbAddr() const { return lbAddr_; }
    const std::string& addr(int idx) const { return addrs_.at(idx); }

private:
    CoordinatorConfig cc_;
    NodeConfig nc_;
    std::unique_ptr<LoadBalancer> lb_;
    std::string lbAddr_;
    std::map<int, std::unique_ptr<Node>> nodes_;
    std::map<int, std::string> addrs_;
    std::map<int, uint16_t> ports_;
};

TEST(t01_crc16_and_slot_map_coverage) {
    CHECK(crc16Xmodem("123456789") == 0x31C3);
    CHECK(slotOf("user:3") == 2648);
    CHECK(slotOf("user:1") == 10778);

    for (int n : {5, 6, 7}) {
        std::vector<std::pair<std::string, std::string>> nodes;
        for (int i = 1; i <= n; ++i) nodes.emplace_back("n" + std::to_string(i), "127.0.0.1:" + std::to_string(8000 + i));
        const SlotMap m1 = SlotMap::createInitial(nodes, 1);
        const SlotMap m2 = SlotMap::createInitial(nodes, 1);
        std::string err;
        CHECK(m1.validate(err, 1, true));
        CHECK(m1.diffSlots(m2).empty());
        if (n == 5) {
            CHECK(m1.at(0).primary == "n1" && m1.at(0).hasReplica("n2"));
            CHECK(m1.at(3276).primary == "n1" && m1.at(3276).hasReplica("n2"));
            CHECK(m1.at(3277).primary == "n2" && m1.at(3277).hasReplica("n3"));
            CHECK(m1.at(6553).primary == "n2" && m1.at(6553).hasReplica("n3"));
            CHECK(m1.at(6554).primary == "n3" && m1.at(6554).hasReplica("n4"));
            CHECK(m1.at(9830).primary == "n3" && m1.at(9830).hasReplica("n4"));
            CHECK(m1.at(9831).primary == "n4" && m1.at(9831).hasReplica("n5"));
            CHECK(m1.at(13107).primary == "n4" && m1.at(13107).hasReplica("n5"));
            CHECK(m1.at(13108).primary == "n5" && m1.at(13108).hasReplica("n1"));
            CHECK(m1.at(16383).primary == "n5" && m1.at(16383).hasReplica("n1"));
        }
        const rpc::Strings ser = m1.serialize();
        SlotMap dec;
        CHECK(SlotMap::deserialize(ser, 0, dec));
        CHECK(m1.diffSlots(dec).empty());
    }
}

TEST(t02_put_get_routing_five_nodes) {
    DynamicCluster c(5);
    std::set<std::string> vias;
    std::set<std::string> served;
    for (int i = 0; i < 5; ++i) {
        const rpc::Reply r = c.lb("put", {"user:3", "v" + std::to_string(i)});
        CHECK(r.ok && r.values.size() >= 6);
        served.insert(r.values[0]);
        vias.insert(r.values[1]);
        CHECK(r.values[2] == "2648");
    }
    CHECK(vias.size() == 5);
    CHECK(served == std::set<std::string>({"n1"}));
    CHECK(waitFor([&] { return c.converged(); }));

    std::set<std::string> getVias;
    for (int i = 0; i < 5; ++i) {
        const rpc::Reply r = c.lb("get", {"user:3"});
        CHECK(r.ok && r.values[0] == "1" && r.values[1] == "v4");
        getVias.insert(r.values[3]);
    }
    CHECK(getVias.size() == 5);
}

TEST(t03_ten_thousand_keys_rf2_no_stray_copies) {
    DynamicCluster c(5);
    const int kKeys = 10000;
    std::vector<std::thread> writers;
    std::atomic<int> errs{0};
    for (int t = 0; t < 4; ++t) {
        writers.emplace_back([&, t] {
            rpc::Client lb(c.lbAddr(), 3000);
            for (int i = t; i < kKeys; i += 4) {
                if (!lb.call("put", {"k:" + std::to_string(i), "val:" + std::to_string(i)}).ok) ++errs;
            }
        });
    }
    for (auto& w : writers) w.join();
    CHECK(errs == 0);
    CHECK(waitFor([&] { return c.converged(); }, 15000));

    long long totalPrimary = 0, totalReplica = 0, totalLive = 0;
    for (int i = 1; i <= 5; ++i) {
        const rpc::Reply s = c.node(i, "stats");
        CHECK(s.ok && s.values.size() >= 12);
        long long live = 0, pk = 0, rk = 0;
        parseInt(s.values[1], live);
        parseInt(s.values[4], pk);
        parseInt(s.values[5], rk);
        CHECK(live == pk + rk);
        totalLive += live;
        totalPrimary += pk;
        totalReplica += rk;
    }
    CHECK(totalPrimary == kKeys);
    CHECK(totalReplica == kKeys);
    CHECK(totalLive == 2 * kKeys);

    // Spot-check via local-get on all 5 nodes: each key lives ONLY on its primary & replica.
    const SlotMap m = c.coord()->currentMap();
    std::vector<rpc::Client> nodeClients;
    for (int i = 1; i <= 5; ++i) nodeClients.emplace_back(c.addr(i), 1000);
    for (int k = 0; k < kKeys; k += 25) {
        const std::string key = "k:" + std::to_string(k);
        const SlotInfo& si = m.at(slotOf(key));
        int foundCopies = 0;
        for (int i = 1; i <= 5; ++i) {
            const std::string nid = "n" + std::to_string(i);
            const rpc::Reply lg = nodeClients[static_cast<size_t>(i - 1)].call("local-get", {key});
            CHECK(lg.ok);
            const bool expectedOwner = (si.holds(nid));
            if (lg.values[0] == "1") {
                CHECK(expectedOwner);
                ++foundCopies;
            } else {
                CHECK(!expectedOwner);
            }
        }
        CHECK(foundCopies == 2);
    }
}

TEST(t04_stale_read_on_replica_then_converges) {
    DynamicCluster c(5);
    CHECK(c.lb("put", {"user:3", "Minh"}).ok);
    CHECK(waitFor([&] { return c.converged(); }));

    // Pause replication from n1 (primary of user:3) -> n2 (replica) keeps Minh briefly.
    c.ptr(1)->setReplicationPaused(true);
    CHECK(c.lb("put", {"user:3", "Mai"}).ok);

    const rpc::Reply repBefore = c.node(2, "local-get", {"user:3"});
    CHECK(repBefore.ok && repBefore.values[0] == "1" && repBefore.values[1] == "Minh");
    const rpc::Reply rpcDown = rpc::Client("127.0.0.1:1", 100).call("get", {"user:3"});
    CHECK(!rpcDown.ok && rpcDown.ioError);

    c.ptr(1)->setReplicationPaused(false);
    CHECK(waitFor([&] {
        const rpc::Reply r = c.node(2, "local-get", {"user:3"});
        return r.ok && r.values[0] == "1" && r.values[1] == "Mai";
    }));
}

TEST(t05_tombstone_wins_over_stale_replica) {
    DynamicCluster c(5);
    CHECK(c.lb("put", {"user:3", "Minh"}).ok);
    CHECK(waitFor([&] { return c.converged(); }));

    c.ptr(1)->setReplicationPaused(true);
    c.ptr(2)->setReplicationPaused(true);
    CHECK(c.lb("delete", {"user:3"}).ok);
    CHECK(c.node(2, "local-get", {"user:3"}).values[1] == "Minh");

    c.ptr(1)->setReplicationPaused(false);
    c.ptr(2)->setReplicationPaused(false);
    CHECK(waitFor([&] { return c.converged(); }));
    CHECK(c.node(1, "local-get", {"user:3"}).values[0] == "0");
    CHECK(c.node(2, "local-get", {"user:3"}).values[0] == "0");
    CHECK(c.lb("get", {"user:3"}).values[0] == "0");
}

TEST(t06_anti_entropy_recovers_replica_without_gossip) {
    NodeConfig nc;
    nc.rounds = 0; // gossip off
    nc.syncMs = 80;
    DynamicCluster c(5, CoordinatorConfig{}, nc);
    for (int i = 0; i < 40; ++i) CHECK(c.lb("put", {"ae:" + std::to_string(i), "v" + std::to_string(i)}).ok);
    CHECK(waitFor([&] { return c.converged(); }, 8000));

    c.stopNode(2);
    CHECK(c.lb("put", {"user:3", "after-stop"}).ok);
    c.restartNode(2);
    CHECK(waitFor([&] { return c.allReady(5) && c.converged(); }, 10000));
    // Repair may choose a different replica after n2 loses its RAM.
    const auto map = c.coord()->currentMap();
    const auto& slot = map.at(slotOf("user:3"));
    CHECK(slot.replicas.size() == 1);
    for (const auto& id : {slot.primary, slot.replicas.at(0)}) {
        const auto lg = rpc::Client(map.addressOf(id)).call("local-get", {"user:3"});
        CHECK(lg.ok && lg.values.at(0) == "1" && lg.values.at(1) == "after-stop");
    }
}

TEST(t07_kill_n1_failover_repair_and_rebalance) {
    DynamicCluster c(5);
    CHECK(c.lb("put", {"user:3", "Minh"}).ok); // slot 2648: n1 primary, n2 replica
    CHECK(c.lb("put", {"user:1", "An"}).ok);   // slot 10778: n4 primary, n5 replica
    CHECK(waitFor([&] { return c.converged(); }));

    c.stopNode(1);
    // Wait for n2 to take over A and RF=2 repair + rebalance across 4 remaining nodes.
    CHECK(waitFor([&] {
        const rpc::Reply loc = c.lb("locate", {"user:3"});
        return loc.ok && loc.values[1] != "n1" && !loc.values[3].empty() && loc.values[7] == "ACTIVE";
    }, 8000));
    CHECK(waitFor([&] { return c.lb("put", {"user:3", "Lan"}).ok; }, 5000));
    const rpc::Reply g1 = c.lb("get", {"user:1"});
    CHECK(g1.ok && g1.values.size() >= 2 && g1.values[1] == "An");
    CHECK(waitFor([&] { return c.converged(); }, 10000));
    const rpc::Reply g3 = c.lb("get", {"user:3"});
    CHECK(g3.ok && g3.values.size() >= 2 && g3.values[1] == "Lan");
}

TEST(t08_lease_expiry_prevents_split_brain_writes) {
    CoordinatorConfig cc;
    cc.checkMs = 60;
    cc.suspectFailures = 2;
    cc.leaseMs = 350;
    cc.clockMarginMs = 80;
    cc.rebalanceDelayMs = 5000;
    DynamicCluster c(5, cc);
    CHECK(c.lb("put", {"user:3", "v1"}).ok);
    CHECK(waitFor([&] { return c.converged(); }));

    // Isolate n1 from coordinator while process keeps running.
    c.ptr(1)->setCoordinatorIsolated(true);
    CHECK(waitFor([&] { return !c.ptr(1)->leaseValid(); }, 3000));
    // Old primary refuses direct writes once lease expires.
    const rpc::Reply directOld = c.node(1, "put", {"user:3", "split-brain"});
    CHECK(!directOld.ok);

    // Stale ownerEpoch forwarded write must also be rejected once n2 takes over.
    CHECK(waitFor([&] {
        const rpc::Reply loc = c.lb("locate", {"user:3"});
        return loc.ok && loc.values[1] == "n2";
    }, 5000));
    const rpc::Reply staleFwd =
        c.node(2, "owner-put", {"user:3", "bad", "r1", "2648", "1", "n1", "1"});
    CHECK(!staleFwd.ok && staleFwd.error.rfind("STALE_MAP", 0) == 0);

    c.ptr(1)->setCoordinatorIsolated(false);
    CHECK(waitFor([&] { return c.allReady(5) && c.converged(); }, 10000));
}

TEST(t09_restart_and_reconnect_do_not_overwrite_newer_data) {
    DynamicCluster c(5);
    CHECK(c.lb("put", {"user:3", "Minh"}).ok);
    CHECK(c.lb("put", {"delme:1", "temp"}).ok);
    CHECK(waitFor([&] { return c.converged(); }));

    // Isolate n1 (keeping old RAM) and kill/wait failover, update & delete keys while n1 is absent.
    c.stopNode(1);
    CHECK(waitFor([&] {
        const rpc::Reply loc = c.lb("locate", {"user:3"});
        return loc.ok && loc.values[1] != "n1" && loc.values[7] == "ACTIVE";
    }, 8000));
    CHECK(c.lb("put", {"user:3", "Mai"}).ok);
    CHECK(c.lb("delete", {"delme:1"}).ok);
    CHECK(waitFor([&] { return c.converged(); }, 8000));

    c.restartNode(1);
    CHECK(waitFor([&] { return c.allReady(5) && c.converged(); }, 10000));
    CHECK(c.lb("get", {"user:3"}).values[1] == "Mai");
    CHECK(c.lb("get", {"delme:1"}).values[0] == "0");

    // Also test stale-epoch entry rejected directly via apply/gossip on active owner.
    const rpc::Reply loc = c.lb("locate", {"user:3"});
    const std::string primaryAddr = loc.values[2];
    const rpc::Reply staleGossip = rpc::Client(primaryAddr).call(
        "gossip", {"v2", "1", "2648", "1", "user:3", "RESURRECT", "0", "1", "9999999999999", "n1"});
    CHECK(staleGossip.ok);
    CHECK(c.lb("get", {"user:3"}).values[1] == "Mai");
}

TEST(t10_join_and_leave_under_concurrent_writes) {
    CoordinatorConfig cc;
    cc.migrationBatchSlots = 1024;
    DynamicCluster c(5, cc);

    std::atomic<bool> stopWriter{false};
    std::map<std::string, std::string> expected; // key -> last acked value ("" for deleted)
    std::mutex expMu;
    std::thread writer([&] {
        rpc::Client lb(c.lbAddr(), 3000);
        int seq = 0;
        while (!stopWriter.load()) {
            const std::string key = "live:" + std::to_string(seq % 80);
            const bool doDel = (seq % 7 == 0);
            const std::string val = "v-" + std::to_string(seq);
            const rpc::Reply r = doDel ? lb.call("delete", {key}) : lb.call("put", {key, val});
            if (r.ok) {
                std::lock_guard<std::mutex> lock(expMu);
                expected[key] = doDel ? "__DELETED__" : val;
            }
            ++seq;
            sleepMs(5);
        }
    });

    sleepMs(100);
    c.addNode(6, 0);
    auto balancedAndIdle = [&](size_t want) {
        if (!c.allReady(want)) return false;
        const rpc::Reply cs = c.lb("cluster-status");
        const rpc::Reply ts = c.lb("transfer-status");
        if (!cs.ok || cs.values[0] != "OK" || !ts.ok || ts.values[0] != "IDLE") return false;
        for (size_t i = 4; i + 6 < cs.values.size(); i += 7) {
            if (cs.values[i + 3] == "READY" && std::stoi(cs.values[i + 4]) < 2000) return false;
        }
        return true;
    };
    CHECK(waitFor([&] { return balancedAndIdle(6); }, 15000));
    sleepMs(150);
    CHECK(rpc::Client(c.lbAddr(), 30000).call("leave", {"n6"}).ok);
    c.stopNode(6);
    CHECK(waitFor([&] {
        const rpc::Reply cs = c.lb("cluster-status");
        const rpc::Reply ts = c.lb("transfer-status");
        return cs.ok && cs.values[0] == "OK" && ts.ok && ts.values[0] == "IDLE";
    }, 15000));

    stopWriter.store(true);
    writer.join();
    CHECK(waitFor([&] { return c.converged(); }, 10000));

    std::lock_guard<std::mutex> lock(expMu);
    CHECK(!expected.empty());
    for (const auto& [key, want] : expected) {
        const rpc::Reply r = c.lb("get", {key});
        CHECK(r.ok);
        if (want == "__DELETED__") CHECK(r.values[0] == "0");
        else { if (r.values[0] != "1" || r.values[1] != want) std::fprintf(stderr, "MISMATCH key=%s want=%s got=(%s,%s)\n", key.c_str(), want.c_str(), r.values[0].c_str(), r.values[1].c_str()); CHECK(r.values[0] == "1" && r.values[1] == want); }
    }
}

TEST(t11_migration_abort_and_idempotent_batch) {
    CoordinatorConfig cc;
    cc.migrationBatchSlots = 2048;
    DynamicCluster c(5, cc);
    for (int i = 0; i < 60; ++i) CHECK(c.lb("put", {"mig:" + std::to_string(i), "v" + std::to_string(i)}).ok);
    CHECK(waitFor([&] { return c.converged(); }));

    // Idempotent duplicate transfer-batch with same seq on n1.
    rpc::Strings batch = {"test-tx", "0", "0-10"};
    Entry e;
    e.value = "hello";
    e.writeEpoch = 1;
    e.ts = 100;
    e.origin = "n1";
    appendEntryV2(batch, "user:3", e);
    const rpc::Reply b1 = c.node(1, "transfer-batch", batch);
    const rpc::Reply b2 = c.node(1, "transfer-batch", batch);
    CHECK(b1.ok && b2.ok && b1.values == b2.values && b1.values[0] == "1");
    CHECK(c.node(1, "abort", {"test-tx"}).ok);

    // Fault-inject abort_before_commit during n6 join, ensure no data loss and source retained.
    c.coord()->setFaultInject("abort_before_commit");
    c.addNode(6, 0);
    CHECK(waitFor([&] {
        const auto hist = c.coord()->recentTransfers();
        for (const auto& h : hist) {
            if (h.outcome.rfind("ABORTED", 0) == 0) return true;
        }
        return false;
    }, 10000));
    CHECK(waitFor([&] { return c.allReady(6) && c.converged(); }, 15000));
    for (int i = 0; i < 60; ++i) {
        const rpc::Reply r = c.lb("get", {"mig:" + std::to_string(i)});
        CHECK(r.ok && r.values[0] == "1" && r.values[1] == "v" + std::to_string(i));
    }
}

TEST(t12_loss_before_replication_and_both_owners_down_unavailable) {
    DynamicCluster c(5);
    c.ptr(1)->setReplicationPaused(true);
    CHECK(c.lb("put", {"user:3", "unreplicated"}).ok);
    // Kill primary n1 immediately before replication reaches n2, then also kill replica n2.
    c.stopNode(1);
    c.stopNode(2);
    CHECK(waitFor([&] {
        const rpc::Reply loc = c.lb("locate", {"user:3"});
        return loc.ok && loc.values[7] == "UNAVAILABLE";
    }, 8000));

    // Must report SLOT_UNAVAILABLE, NEVER return found=0 (nil)!
    const rpc::Reply g = c.lb("get", {"user:3"});
    CHECK(!g.ok && g.error == "SLOT_UNAVAILABLE");
    const rpc::Reply p = c.lb("put", {"user:3", "x"});
    CHECK(!p.ok && p.error == "SLOT_UNAVAILABLE");

    // Unrelated slots owned by n3/n4/n5 still work!
    CHECK(c.lb("put", {"user:1", "still-ok"}).ok);
    CHECK(c.lb("get", {"user:1"}).values[1] == "still-ok");
}

TEST(t13_lb_restart_metadata_duplicate_id_and_corrupt_meta) {
    const std::string metaPath = "/tmp/gossipkv_test_coord_" + std::to_string(::getpid()) + ".meta";
    std::remove(metaPath.c_str());

    {
        CoordinatorConfig cc;
        cc.metaFile = metaPath;
        cc.leaseMs = 350;
        cc.clockMarginMs = 80;
        DynamicCluster c(5, cc);
        CHECK(c.lb("put", {"user:3", "persisted"}).ok);
        CHECK(waitFor([&] { return c.converged(); }));

        // Duplicate nodeId n1 while n1 is active must be rejected.
        auto dup = c.makeNode(1, 0);
        const rpc::Reply jr = c.lb("join", {"n1", dup->address(), std::to_string(dup->incarnation()),
                                            std::to_string(kProtocolVersion)});
        CHECK(!jr.ok && jr.error.rfind("DUPLICATE_NODE_ID", 0) == 0);

        const uint64_t verBefore = c.coord()->currentMap().mapVersion;
        c.restartLb(cc);
        CHECK(c.coord()->currentMap().mapVersion == verBefore);
        CHECK(waitFor([&] { return c.allReady(5); }, 8000));
        CHECK(waitFor([&] {
            const rpc::Reply r = c.lb("get", {"user:3"});
            return r.ok && r.values.size() >= 2 && r.values[1] == "persisted";
        }, 5000));
    }

    // Corrupt metadata file -> coordinator blocks and refuses writes.
    {
        std::ofstream corrupt(metaPath, std::ios::trunc);
        corrupt << "CORRUPT_HEADER\n";
    }
    {
        CoordinatorConfig cc;
        cc.metaFile = metaPath;
        cc.requireMeta = true;
        LoadBalancer lb(cc);
        std::string err;
        lb.listen("127.0.0.1", 0, err);
        lb.start();
        CHECK(lb.coordinator()->isMetadataBlocked());
        const rpc::Reply r = rpc::Client("127.0.0.1:" + std::to_string(lb.port())).call("put", {"a", "b"});
        CHECK(!r.ok && r.error == "COORDINATOR_METADATA_ERROR");
        lb.stop();
    }
    std::remove(metaPath.c_str());
}

TEST(t14_both_holders_resume_with_ram) {
    DynamicCluster c(5);
    CHECK(c.lb("put", {"user:3", "Minh"}).ok);
    CHECK(waitFor([&] { return c.converged(); }));
    for (int id : {1, 2}) c.ptr(id)->setCoordinatorIsolated(true);
    CHECK(waitFor([&] { return c.lb("get", {"user:3"}).error == "SLOT_UNAVAILABLE"; }, 8000));
    for (int id : {1, 2}) c.ptr(id)->setCoordinatorIsolated(false);
    CHECK(waitFor([&] { return c.allReady(5) && c.converged(); }, 20000));
    CHECK(c.lb("get", {"user:3"}).values.at(1) == "Minh");
    CHECK(waitFor([&] { return c.lb("put", {"user:3", "Mai"}).ok; }));
    CHECK(waitFor([&] { return c.converged(); }, 10000));
    CHECK(c.lb("get", {"user:3"}).values.at(1) == "Mai");
}

TEST(t15_restart_empty_is_not_recovery) {
    DynamicCluster c(5);
    CHECK(c.lb("put", {"user:3", "Minh"}).ok);
    CHECK(waitFor([&] { return c.converged(); }));
    c.stopNode(1);
    c.stopNode(2);
    CHECK(waitFor([&] { return c.lb("get", {"user:3"}).error == "SLOT_UNAVAILABLE"; }, 8000));
    c.restartNode(1);
    c.restartNode(2);
    CHECK(waitFor([&] { return c.allReady(5); }, 10000));
    CHECK(c.lb("locate", {"user:3"}).values.at(7) == "UNAVAILABLE");
    CHECK(c.lb("get", {"user:3"}).error == "SLOT_UNAVAILABLE");
}

TEST(t15_fast_replica_restart_cannot_inherit_data) {
    // Leave the migration worker stopped to model a primary that cannot
    // supply a snapshot between the replica's restart and the next failure.
    CoordinatorConfig cc;
    cc.expectedInitialNodes = 5;
    Coordinator coord(cc);
    std::string error;
    CHECK(coord.init(error));
    auto join = [&](const std::string& id, const std::string& incarnation) {
        CHECK(coord.handle("join", {id, "127.0.0.1:0", incarnation, std::to_string(kProtocolVersion)}).ok);
    };
    auto ready = [&](const std::string& id, const std::string& incarnation) {
        const auto reply = coord.handle("ready", {id, incarnation, std::to_string(coord.currentMap().mapVersion)});
        CHECK(reply.ok && reply.values.at(0) == "READY");
    };
    for (int i = 1; i <= 5; ++i) join("n" + std::to_string(i), "1");
    for (int i = 1; i <= 5; ++i) ready("n" + std::to_string(i), "1");
    const int slot = slotOf("user:3");
    const auto before = coord.currentMap().at(slot);
    CHECK(before.primary == "n1" && before.holds("n2"));
    join("n2", "2");
    ready("n2", "2");
    const auto after = coord.currentMap().at(slot);
    CHECK(after.primary == "n1" && !after.holds("n2"));
    CHECK(after.ownerEpoch > before.ownerEpoch);
    join("n1", "2");
    CHECK(coord.currentMap().at(slot).state == SlotState::Unavailable);
}

TEST(t16_multiple_replicas_and_failover) {
    CoordinatorConfig cc;
    cc.replicas = 2;
    DynamicCluster c(5, cc);
    CHECK(c.lb("put", {"user:3", "Lan"}).ok);
    CHECK(waitFor([&] { return c.converged(); }));
    auto checkCopies = [&](const std::string& value) {
        const auto m = c.coord()->currentMap();
        std::string error;
        CHECK(m.validate(error, 2));
        const auto& owners = m.at(slotOf("user:3"));
        CHECK(c.lb("locate", {"user:3"}).values.size() == 10);
        for (int i = 1; i <= 6; ++i) {
            if (!c.ptr(i)) continue;
            const auto r = c.node(i, "local-get", {"user:3"});
            const bool found = owners.holds("n" + std::to_string(i));
            CHECK(r.ok && r.values[0] == (found ? "1" : "0"));
            if (found) CHECK(r.ok && r.values[1] == value);
        }
    };
    checkCopies("Lan");
    c.stopNode(1);
    CHECK(waitFor([&] {
        return c.lb("locate", {"user:3"}).values.at(1) != "n1" && c.converged();
    }, 20000));
    CHECK(waitFor([&] { return c.lb("put", {"user:3", "Mai"}).ok; }));
    c.addNode(6, 0);
    CHECK(waitFor([&] {
        if (!c.allReady(5) || !c.converged()) return false;
        const auto m = c.coord()->currentMap();
        return m.primaryCounts().at("n6") >= 3276 && m.replicaCounts().at("n6") >= 6552;
    }, 30000));
    checkCopies("Mai");
    CHECK(c.lb("delete", {"user:3"}).ok);
    CHECK(waitFor([&] { return c.converged(); }, 10000));
    for (int i = 2; i <= 6; ++i)
        CHECK(c.node(i, "local-get", {"user:3"}).values.at(0) == "0");
}

TEST(t17_commit_failure_and_replay) {
    CoordinatorConfig cc;
    cc.metaFile = "/tmp/ds_commit_" + std::to_string(::getpid()) + ".meta";
    {
        DynamicCluster c(5, cc);
        CHECK(c.lb("put", {"user:3", "saved"}).ok);
        CHECK(waitFor([&] { return c.converged(); }));
        c.coord()->setFaultInject("reject_install");
        c.addNode(6, 0);
        CHECK(waitFor([&] {
            for (const auto& tx : c.coord()->recentTransfers())
                if (tx.outcome.find("ABORTED:install failed") == 0) return true;
            return false;
        }, 10000));
        c.coord()->setFaultInject("hold_commit");
        CHECK(waitFor([&] {
            const auto ts = c.lb("transfer-status");
            return ts.ok && ts.values.at(6) == "COMMITTED";
        }, 10000));
        CHECK(c.lb("transfer-status").values.at(0) == "ACTIVE");
        c.restartLb(cc);
        CHECK(waitFor([&] { return c.allReady(6) && c.converged(); }, 30000));
        CHECK(c.lb("get", {"user:3"}).values.at(1) == "saved");
        CHECK(waitFor([&] { return c.lb("put", {"user:3", "new"}).ok; }));
    }
    std::remove(cc.metaFile.c_str());
}

TEST(t18_lb_restart_before_replication_keeps_primary) {
    CoordinatorConfig cc;
    cc.metaFile = "/tmp/gossipkv_restart_" + std::to_string(::getpid()) + ".meta";
    std::remove(cc.metaFile.c_str());
    cc.leaseMs = 380;
    cc.clockMarginMs = 60;
    cc.checkMs = 15;
    NodeConfig nc;
    nc.heartbeatMs = 180;
    {
        DynamicCluster c(2, cc, nc);
        c.ptr(1)->setReplicationPaused(true);
        c.ptr(2)->setReplicationPaused(true);
        CHECK(c.lb("put", {"user:3", "fresh"}).ok);
        CHECK(c.node(2, "local-get", {"user:3"}).values.at(0) == "0");
        const auto before = c.coord()->currentMap();
        c.restartLb(cc);
        CHECK(waitFor([&] { return c.allReady(2); }));
        CHECK(c.coord()->currentMap().mapVersion == before.mapVersion);
        CHECK(c.coord()->currentMap().diffSlots(before).empty());
        CHECK(c.node(1, "local-get", {"user:3"}).values.at(1) == "fresh");
        c.ptr(1)->setReplicationPaused(false);
        c.ptr(2)->setReplicationPaused(false);
        CHECK(waitFor([&] { return c.converged(); }));
        CHECK(c.lb("get", {"user:3"}).values.at(1) == "fresh");
    }
    std::remove(cc.metaFile.c_str());
}

TEST(t19_replica_expires_first_then_resumes_alone) {
    CoordinatorConfig cc;
    cc.metaFile = "/tmp/gossipkv_retained_" + std::to_string(::getpid()) + ".meta";
    std::remove(cc.metaFile.c_str());
    cc.leaseMs = 350;
    cc.clockMarginMs = 80;
    {
        DynamicCluster c(2, cc);
        // n1 is a replica for user:1 and primary for user:3.
        for (auto key : {"user:1", "user:3"}) CHECK(c.lb("put", {key, "saved"}).ok);
        CHECK(waitFor([&] { return c.converged(); }));
        c.ptr(1)->setCoordinatorIsolated(true);
        CHECK(waitFor([&] { return c.lb("cluster-status").values.at(7) == "DOWN"; }));
        const auto reduced = c.coord()->currentMap();
        CHECK(!reduced.at(slotOf("user:1")).holds("n1"));
        CHECK(!c.lb("leave", {"n1"}).ok);
        // Even if the isolated node sees the intermediate map, its copy
        // must survive quarantine and a coordinator restart.
        CHECK(c.node(1, "set-map", reduced.serialize()).ok);
        CHECK(c.node(1, "local-get", {"user:1"}).values.at(0) == "0");
        c.restartLb(cc);
        CHECK(waitFor([&] { return c.allReady(1); }));
        c.ptr(2)->setCoordinatorIsolated(true);
        CHECK(waitFor([&] { return c.lb("locate", {"user:1"}).values.at(7) == "UNAVAILABLE"; }));
        c.ptr(1)->setCoordinatorIsolated(false);
        for (auto key : {"user:1", "user:3"}) {
            CHECK(waitFor([&] {
                const auto r = c.lb("get", {key});
                return r.ok && r.values.at(1) == "saved";
            }));
        }
        c.ptr(2)->setCoordinatorIsolated(false);
        CHECK(waitFor([&] { return c.allReady(2) && c.converged(); }, 30000));
    }
    std::remove(cc.metaFile.c_str());
}

TEST(t20_leave_refuses_down_node_with_only_copy) {
    CoordinatorConfig cc;
    cc.replicas = 0;
    cc.leaseMs = 350;
    cc.clockMarginMs = 80;
    DynamicCluster c(2, cc);
    CHECK(c.lb("put", {"user:3", "only"}).ok);
    c.ptr(1)->setCoordinatorIsolated(true);
    CHECK(waitFor([&] { return c.lb("locate", {"user:3"}).values.at(7) == "UNAVAILABLE"; }));
    const auto left = c.lb("leave", {"n1"});
    CHECK(!left.ok && left.error.find("still holds slots") != std::string::npos);
    c.ptr(1)->setCoordinatorIsolated(false);
    CHECK(waitFor([&] {
        const auto r = c.lb("get", {"user:3"});
        return r.ok && r.values.at(1) == "only";
    }));
}

// Drive coordinator transitions without starting TCP servers.
void joinPair(Coordinator& coord) {
    std::string error;
    CHECK(coord.init(error));
    for (const auto id : {"n1", "n2"})
        CHECK(coord.handle("join", {id, "127.0.0.1:0", "1", std::to_string(kProtocolVersion)}).ok);
    CHECK(coord.handle("ready", {"n2", "1", "1"}).ok);
}

TEST(t21_crash_between_join_and_ready) {
    CoordinatorConfig cc;
    cc.expectedInitialNodes = 2;
    cc.checkMs = 30;
    cc.suspectFailures = 3;
    Coordinator coord(cc);
    joinPair(coord);
    coord.start();
    CHECK(waitFor([&] {
        coord.handle("heartbeat", {"n2", "1", "1"});
        return coord.handle("cluster-status", {}).values.at(7) == "DOWN";
    }));
    const auto slot = coord.currentMap().at(slotOf("user:3"));
    CHECK(slot.state == SlotState::Active && slot.primary == "n2");
    CHECK(coord.handle("cluster-status", {}).values.at(0) == "DEGRADED");
}

TEST(t22_stop_during_leave_is_not_success) {
    Coordinator coord;
    joinPair(coord);
    CHECK(coord.handle("ready", {"n1", "1", "1"}).ok);
    rpc::Reply result;
    std::thread client([&] { result = coord.handle("leave", {"n1"}); });
    CHECK(waitFor([&] { return coord.handle("cluster-status", {}).values.at(7) == "LEAVING"; }));
    coord.stop();
    client.join();
    CHECK(!result.ok);
    CHECK(coord.currentMap().primaryCounts().at("n1") == 8192);
}

TEST(t23_metadata_failure_blocks_leases_and_preserves_last_map) {
    CoordinatorConfig cc;
    const auto path = "/tmp/gossipkv_write_" + std::to_string(::getpid());
    cc.metaFile = path + "/coord.meta";
    std::string error;
    {
        Coordinator missing(cc);
        CHECK(!missing.init(error));
        CHECK(missing.isMetadataBlocked());
        CHECK(missing.handle("cluster-status", {}).values.at(0) == "BLOCKED");
    }
    CHECK(std::filesystem::create_directory(path));
    Coordinator coord(cc);
    joinPair(coord);
    const auto before = coord.currentMap();
    // A directory at the temporary file path makes the next write fail
    // deterministically, including on machines running the tests as root.
    CHECK(std::filesystem::create_directory(cc.metaFile + ".tmp"));
    const auto join = coord.handle("join", {"n3", "127.0.0.1:0", "1", std::to_string(kProtocolVersion)});
    CHECK(!join.ok && join.error.find("METADATA_WRITE_FAILED") != std::string::npos);
    CHECK(coord.handle("cluster-status", {}).values.at(0) == "BLOCKED");
    CHECK(coord.readyEndpoints().empty());
    CHECK(!coord.handle("get-map", {}).ok);
    CHECK(!coord.handle("heartbeat", {"n2", "1", "1"}).ok);
    CHECK(!coord.handle("ready", {"n1", "1", "2"}).ok);
    CHECK(std::filesystem::remove(cc.metaFile + ".tmp"));
    cc.requireMeta = true;
    Coordinator restored(cc);
    CHECK(restored.init(error));
    CHECK(restored.currentMap().mapVersion == before.mapVersion);
    CHECK(restored.currentMap().nodeAddrs == before.nodeAddrs);
    CHECK(std::filesystem::remove(cc.metaFile));
    CHECK(std::filesystem::remove(path));
}

TEST(t24_restarted_replica_cannot_recover_from_previous_ram) {
    CoordinatorConfig cc;
    cc.leaseMs = 350;
    cc.clockMarginMs = 80;
    DynamicCluster c(2, cc);
    CHECK(c.lb("put", {"user:1", "saved"}).ok);
    CHECK(waitFor([&] { return c.converged(); }));
    c.stopNode(1);
    CHECK(waitFor([&] { return c.lb("cluster-status").values.at(7) == "DOWN"; }));
    // Remove the only snapshot source before the empty replacement joins.
    c.stopNode(2);
    c.restartNode(1);
    CHECK(waitFor([&] {
        const auto status = c.lb("cluster-status");
        return status.values.at(7) == "READY" && status.values.at(14) == "DOWN";
    }));
    CHECK(c.lb("locate", {"user:1"}).values.at(7) == "UNAVAILABLE");
    CHECK(waitFor([&] { return c.lb("get", {"user:1"}).error == "SLOT_UNAVAILABLE"; }));
}

} // namespace

int main(int argc, char** argv) {
    const std::string prefix = argc > 1 ? argv[1] : "";
    int run = 0;
    for (const Test& t : tests()) {
        if (std::string(t.name).rfind(prefix, 0) != 0) continue;
        const int before = failures;
        std::printf("%-45s", t.name);
        std::fflush(stdout);
        const int64_t start = steadyMs();
        t.fn();
        std::printf("%s (%lld ms)\n", failures == before ? "ok" : "FAILED", static_cast<long long>(steadyMs() - start));
        ++run;
    }
    std::printf("%d tests, %s\n", run, failures ? "FAILURES" : "all passed");
    return failures ? 1 : 0;
}
