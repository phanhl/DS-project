#pragma once
// Coordinator for dynamic sharding: membership, leases, failover, metadata
// persistence, and safe slot migrations. Hosted inside kvlb (or standalone in tests).

#include <atomic>
#include <bitset>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common.h"
#include "migration.h"
#include "rpc.h"
#include "slot_map.h"

namespace kv {

struct CoordinatorConfig {
    int replicas = 1;
    size_t expectedInitialNodes = 0; // wait for this many nodes before building initial SlotMap (0 = 1+)
    int checkMs = 500;
    int timeoutMs = 1000;
    int suspectFailures = 3;
    int leaseMs = 2500;
    int clockMarginMs = 500;
    int rebalanceDelayMs = 5000;
    int migrationBatchSlots = 512;
    int migrationBatchBytes = 256 * 1024;
    std::string metaFile;
    bool requireMeta = false;
    bool log = false;
};

struct ReadyEndpoint {
    std::string id;
    std::string address;
    uint64_t incarnation = 0;
};

class Coordinator {
public:
    explicit Coordinator(CoordinatorConfig config = {});
    ~Coordinator() { stop(); }

    bool init(std::string& error); // loads metadata if configured
    void start();
    void stop();

    rpc::Reply handle(const std::string& method, const rpc::Strings& args);

    // Used by LoadBalancer in dynamic mode.
    std::vector<ReadyEndpoint> readyEndpoints();
    void reportIoFailure(const std::string& nodeId, uint64_t incarnation);
    bool isMetadataBlocked() const;
    SlotMap currentMap();
    std::vector<CompletedMigration> recentTransfers();

    // Test / control helpers.
    bool setFaultInject(const std::string& kind); // e.g. "abort_before_commit"

private:
    struct MemberRecord {
        std::string id;
        std::string address;
        uint64_t incarnation = 0;
        NodeState state = NodeState::Joining;
        bool lbHealthy = true;
        bool retired = false;
        int consecutiveFailures = 0;
        int64_t lastSeenSteadyMs = 0;
        int64_t downSinceSteadyMs = 0;
        int64_t leaseUntilSteadyMs = 0;
        uint64_t ackedMapVersion = 0;
        // Former copies on a DOWN process, never used for routing or promotion
        // while the slot still has an active owner.
        std::bitset<kTotalSlots> retainedSlots;
    };

    void loop();
    void probeHealth();
    void checkSuspectExpiries();
    bool recoverRetainedSlotsLocked(MemberRecord& member);
    bool finishCommit();
    bool runNextMigrationStep();
    bool executeMigration(MigrationPlan plan);
    void broadcastMap(const SlotMap& map);
    void triggerFailoverLocked(const std::string& deadId, bool markDown);
    bool hasSlotsLocked(const MemberRecord& member) const;
    bool retireDrainedMembersLocked();

    bool saveMetadataLocked();
    rpc::Reply metadataFailureLocked() const;
    bool loadMetadata(std::string& error);
    bool isClusterDegradedLocked() const;
    void maybeBootstrapLocked();

    rpc::Reply handleJoin(const rpc::Strings& args);
    rpc::Reply handleHeartbeat(const rpc::Strings& args);
    rpc::Reply handleReady(const rpc::Strings& args);
    rpc::Reply handleLeave(const rpc::Strings& args);
    rpc::Reply handleLocate(const rpc::Strings& args);
    rpc::Reply handleClusterStatus();
    rpc::Reply handleTransferStatus();
    rpc::Reply handleNodes();

    CoordinatorConfig config_;
    mutable std::mutex mutex_;
    std::map<std::string, MemberRecord> members_;
    std::map<std::string, int64_t> downSince_;
    SlotMap slotMap_;
    uint64_t nextTransferSeq_ = 1;
    bool hasActiveMigration_ = false;
    MigrationPlan activeMigration_;
    std::vector<CompletedMigration> history_;
    int64_t recoveringUntilSteadyMs_ = 0;
    bool metadataBlocked_ = false;
    std::string metadataError_;
    std::string faultInject_;

    bool stopping_ = false;
    std::condition_variable wake_;
    std::condition_variable stateChanged_;
    std::thread thread_;
};

} // namespace kv
