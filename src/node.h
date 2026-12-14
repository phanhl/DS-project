#pragma once
// A data node.
//
// In ClusterMode::Full, every node keeps a full copy of the data and
// replicates via epidemic gossip + 64-bucket anti-entropy.
//
// In ClusterMode::Dynamic, the keyspace is partitioned into 16,384 hash slots
// (CRC16-XMODEM % 16384) with configurable replication managed by
// the coordinator inside the LB. Requests arriving at any node are handled
// locally (if owner) or forwarded in 1 hop to the slot's primary. Writes are
// gated by a monotonic lease and ownerEpoch. Gossip and anti-entropy run per
// slot / shared slot range between each slot's primary and replica.

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common.h"
#include "rpc.h"
#include "slot_map.h"

namespace kv {

struct NodeConfig {
    std::string id = "n1";
    std::string host = "127.0.0.1";
    uint16_t port = 0;            // 0 = any free port (tests)
    std::vector<std::string> peers; // host:port of other nodes (full mode)
    ClusterMode mode = ClusterMode::Full;
    std::string lb;               // coordinator/LB address (dynamic mode)
    int replicas = 1;             // replicas besides primary (1 => RF=2)
    int fanout = 2;               // peers each gossip round goes to (full mode)
    int rounds = 3;               // gossip rounds per rumor (0 = no gossip)
    int gossipMs = 100;
    int syncMs = 1000;            // anti-entropy interval (0 = off)
    int heartbeatMs = 250;        // heartbeat / lease renewal interval (dynamic mode)
};

class Node {
public:
    explicit Node(NodeConfig config);
    ~Node() { stop(); }

    bool listen(std::string& error); // bind the port (port() is known after this)
    void start();                    // serve RPCs and run the background loops
    void stop();
    uint16_t port() const { return server_.port(); }
    std::string address() const { return config_.host + ":" + std::to_string(port()); }
    uint64_t incarnation() const { return incarnation_; }
    void setPeers(std::vector<std::string> peers) { config_.peers = std::move(peers); } // before start()
    void setCoordinator(std::string addr) { config_.lb = std::move(addr); }           // before start()

    // Local operations, also used directly by the tests.
    bool apply(const std::string& key, const Entry& entry); // true if newer than ours
    void write(const std::string& key, const std::string& value, bool deleted);
    bool get(const std::string& key, std::string& value);
    std::string digestHash();

    // Dynamic mode inspection / test helpers.
    SlotMap currentMap();
    NodeState state();
    bool leaseValid();
    void setCoordinatorIsolated(bool isolated); // test helper: simulates partition from coordinator
    void setReplicationPaused(bool paused);     // test helper: pauses outbound gossip & anti-entropy

private:
    struct StagingTransfer {
        std::string transferId;
        std::vector<int> slots;
        std::unordered_map<int, std::unordered_map<std::string, Entry>> data;
        uint64_t digest = 0;
        size_t entryCount = 0;
        bool installed = false;
        std::set<uint64_t> appliedSeqs;
    };

    rpc::Reply handle(const std::string& method, const rpc::Strings& args);
    rpc::Reply handleDynamicClient(const std::string& method, const rpc::Strings& args);
    rpc::Reply handleOwnerForwarded(const std::string& method, const rpc::Strings& args);
    rpc::Reply handleMigrationRpc(const std::string& method, const rpc::Strings& args);

    bool merge(const std::string& key, const Entry& entry); // apply() with mutex_ held
    bool mergeBucket(int b, const std::string& key, const Entry& entry);
    bool mergeSlot(int slot, const std::string& key, const Entry& entry);
    uint64_t nextTs();

    void installSlotMapLocked(const SlotMap& next);
    bool refreshMapFromCoordinator();
    std::string nextReqId();
    rpc::Reply applyLocalWrite(int slot, const std::string& key, const std::string& value, bool deleted,
                               uint64_t expectedEpoch, const std::string& reqId, const std::string& via);

    void gossipRound(std::unordered_map<std::string, rpc::Client>& clients);
    void gossipDynamic(std::unordered_map<std::string, rpc::Client>& clients);
    void syncRound(std::unordered_map<std::string, rpc::Client>& clients);
    void syncDynamic(std::unordered_map<std::string, rpc::Client>& clients);
    void heartbeatLoop();
    void loop(int intervalMs, void (Node::*round)(std::unordered_map<std::string, rpc::Client>&));

    NodeConfig config_;
    uint64_t incarnation_ = 0;
    rpc::Server server_;
    std::mutex mutex_; // guards state below; NEVER hold while calling an RPC
    std::array<std::unordered_map<std::string, Entry>, kBuckets> data_;
    std::array<uint64_t, kBuckets> digests_{}; // XOR of entry fingerprints per bucket (full mode)
    std::vector<std::unordered_map<std::string, Entry>> slotData_; // size kTotalSlots in dynamic mode
    std::vector<uint64_t> slotDigests_;                             // size kTotalSlots in dynamic mode
    std::unordered_map<int, std::unordered_map<std::string, Entry>> quarantine_; // isolated data from old map
    long long live_ = 0;                       // keys that are not tombstones
    uint64_t clock_ = 0;                       // highest timestamp seen
    std::unordered_map<std::string, int> rumors_; // key -> rounds it is still gossiped
    std::unordered_map<std::string, int64_t> skipUntil_; // peer -> steadyMs; gossip thread only
    size_t syncPartnerIdx_ = 0;

    // Dynamic sharding / coordinator state (guarded by mutex_)
    NodeState state_ = NodeState::Joining;
    SlotMap slotMap_;
    int64_t leaseUntilSteadyMs_ = 0;
    int64_t leaseTtlMs_ = 2500;
    std::unordered_map<int, std::string> pausedSlots_; // slot -> transferId
    std::unordered_map<std::string, std::vector<std::pair<std::string, Entry>>> snapshots_; // transferId -> entries
    std::unordered_map<std::string, std::vector<int>> snapshotSlots_;
    std::unordered_map<std::string, StagingTransfer> staging_; // transferId -> staged incoming data
    std::atomic<uint64_t> reqSeq_{1};
    std::atomic<bool> coordIsolated_{false};
    std::atomic<bool> replicationPaused_{false};

    bool stopping_ = false;
    std::condition_variable wake_; // wakes background loops at stop()
    std::vector<std::thread> threads_;
};

} // namespace kv
