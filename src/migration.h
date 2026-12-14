#pragma once
// Safe slot migration planning and 6-step execution protocol.

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "common.h"
#include "slot_map.h"

namespace kv {

enum class MigrationPhase { Plan, Prepared, Copying, Verified, Committed, Aborted, Done };

const char* toString(MigrationPhase p);
bool parseMigrationPhase(std::string_view s, MigrationPhase& out);

struct MigrationPlan {
    std::string transferId;
    std::string kind; // REPAIR, REBALANCE, LEAVE
    std::vector<int> slots;
    std::string source;     // nodeId sending snapshot
    std::string target;     // nodeId staging snapshot
    std::string newPrimary; // nodeId after commit
    std::vector<std::string> newReplicas;
    uint64_t newEpoch = 0;
    uint64_t baseMapVersion = 0;
    uint64_t targetMapVersion = 0;
    MigrationPhase phase = MigrationPhase::Plan;
    size_t entryCount = 0;
    std::string expectedDigest;
    size_t bytesTransferred = 0;
    int64_t startedSteadyMs = 0;
};

struct CompletedMigration {
    std::string transferId;
    std::string kind;
    std::string source;
    std::string target;
    size_t slotCount = 0;
    size_t entryCount = 0;
    size_t bytesTransferred = 0;
    int64_t durationMs = 0;
    std::string outcome; // COMMITTED | ABORTED
};

// Selects the next migration (LEAVE > REPAIR > REBALANCE) if any is needed.
bool planNextMigration(const SlotMap& map, const std::map<std::string, NodeState>& states,
                       const std::map<std::string, int64_t>& downSince, int64_t nowMs, int64_t rebalanceDelayMs,
                       int replicas, int maxBatchSlots, uint64_t transferSeq, MigrationPlan& out);

// Applies `plan` onto `current`, bumping mapVersion and ownerEpoch on moved slots.
SlotMap buildCommittedMap(const SlotMap& current, const MigrationPlan& plan);

} // namespace kv
