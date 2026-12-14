#include "migration.h"

#include <algorithm>

namespace kv {

const char* toString(MigrationPhase p) {
    switch (p) {
    case MigrationPhase::Plan: return "PLAN";
    case MigrationPhase::Prepared: return "PREPARED";
    case MigrationPhase::Copying: return "COPYING";
    case MigrationPhase::Verified: return "VERIFIED";
    case MigrationPhase::Committed: return "COMMITTED";
    case MigrationPhase::Aborted: return "ABORTED";
    case MigrationPhase::Done: return "DONE";
    }
    return "ABORTED";
}

bool parseMigrationPhase(std::string_view s, MigrationPhase& out) {
    if (s == "PLAN") out = MigrationPhase::Plan;
    else if (s == "PREPARED") out = MigrationPhase::Prepared;
    else if (s == "COPYING") out = MigrationPhase::Copying;
    else if (s == "VERIFIED") out = MigrationPhase::Verified;
    else if (s == "COMMITTED") out = MigrationPhase::Committed;
    else if (s == "ABORTED") out = MigrationPhase::Aborted;
    else if (s == "DONE") out = MigrationPhase::Done;
    else return false;
    return true;
}

bool planNextMigration(const SlotMap& map, const std::map<std::string, NodeState>& states,
                       const std::map<std::string, int64_t>& downSince, int64_t nowMs, int64_t rebalanceDelayMs,
                       int replicas, int maxBatchSlots, uint64_t transferSeq, MigrationPlan& out) {
    if (map.mapVersion == 0) return false;
    std::vector<std::string> readyNodes;
    std::vector<std::string> leavingNodes;
    for (const auto& [id, st] : states) {
        if (st == NodeState::Ready) readyNodes.push_back(id);
        else if (st == NodeState::Leaving) leavingNodes.push_back(id);
    }
    if (readyNodes.empty()) return false;

    const std::map<std::string, int> pCounts = map.primaryCounts();
    const std::map<std::string, int> rCounts = map.replicaCounts();

    // A transfer installs data on at most one new holder. Never advertise a
    // second new replica until it has received its own verified snapshot.
    const int wanted = std::min(replicas, static_cast<int>(readyNodes.size()) - 1);
    auto leastLoaded = [&](const auto& counts, const SlotInfo* exclude) {
        std::string best;
        for (const auto& id : readyNodes) {
            if (exclude && exclude->holds(id)) continue;
            if (best.empty() || counts.at(id) < counts.at(best)) best = id;
        }
        return best;
    };
    auto plan = [&](int first, const std::string& kind, const std::string& target,
                    const std::string& primary, std::vector<std::string> copies, int limit) {
        const SlotInfo& group = map.at(first);
        out = MigrationPlan{};
        out.transferId = "tx-" + std::to_string(transferSeq);
        out.kind = kind;
        out.source = group.primary;
        out.target = target;
        out.newPrimary = primary;
        out.newReplicas = std::move(copies);
        out.baseMapVersion = map.mapVersion;
        out.targetMapVersion = map.mapVersion + 1;
        for (int s = first; s < kTotalSlots; ++s) {
            const auto& si = map.at(s);
            if (si.state != SlotState::Active || si.primary != group.primary || si.replicas != group.replicas) continue;
            out.slots.push_back(s);
            out.newEpoch = std::max(out.newEpoch, si.ownerEpoch + 1);
            if (static_cast<int>(out.slots.size()) >= std::min(maxBatchSlots, limit)) break;
        }
        return true;
    };
    for (const auto& leaving : leavingNodes) {
        for (int s = 0; s < kTotalSlots; ++s) {
            const auto& si = map.at(s);
            if (si.state != SlotState::Active || !si.holds(leaving)) continue;
            auto copies = si.replicas;
            if (si.primary == leaving) {
                // Prefer a new holder so all existing backups stay in place.
                auto dest = leastLoaded(pCounts, &si);
                if (dest.empty()) dest = leastLoaded(pCounts, nullptr);
                copies.erase(std::remove(copies.begin(), copies.end(), dest), copies.end());
                return plan(s, "LEAVE", dest, dest, copies, maxBatchSlots);
            }
            if (states.at(si.primary) != NodeState::Ready) continue;
            copies.erase(std::remove(copies.begin(), copies.end(), leaving), copies.end());
            const auto dest = leastLoaded(rCounts, &si);
            if (!dest.empty()) copies.push_back(dest);
            return plan(s, "LEAVE", dest, si.primary, copies, maxBatchSlots);
        }
    }

    for (int s = 0; s < kTotalSlots; ++s) {
        const auto& si = map.at(s);
        if (si.state != SlotState::Active || static_cast<int>(si.replicas.size()) >= wanted ||
            states.at(si.primary) != NodeState::Ready) continue;
        const auto dest = leastLoaded(rCounts, &si);
        if (dest.empty()) continue;
        auto copies = si.replicas;
        copies.push_back(dest);
        return plan(s, "REPAIR", dest, si.primary, copies, maxBatchSlots);
    }

    if (readyNodes.size() < 2) return false;
    for (const auto& [id, since] : downSince) {
        if (states.count(id) && states.at(id) == NodeState::Down && nowMs - since < rebalanceDelayMs)
            return false;
    }

    // Move only the donor's excess towards the cluster average. Halving
    // the pairwise gap repeatedly overloads the receiver on a fresh join.
    auto moveCount = [&](int high, int low, int total) {
        const int n = static_cast<int>(readyNodes.size());
        const int toAverage = std::min(high - total / n, (total + n - 1) / n - low);
        return std::clamp(toAverage, 1, (high - low) / 2);
    };
    const auto minP = leastLoaded(pCounts, nullptr);
    const auto maxP = *std::max_element(readyNodes.begin(), readyNodes.end(),
        [&](const auto& a, const auto& b) { return pCounts.at(a) < pCounts.at(b); });
    const int gap = pCounts.at(maxP) - pCounts.at(minP);
    if (gap > 1) {
        for (int s = 0; s < kTotalSlots; ++s) {
            const auto& si = map.at(s);
            if (si.state != SlotState::Active || si.primary != maxP) continue;
            auto copies = si.replicas;
            std::replace(copies.begin(), copies.end(), minP, maxP);
            return plan(s, "REBALANCE", minP, minP, copies,
                        moveCount(pCounts.at(maxP), pCounts.at(minP), kTotalSlots));
        }
    }

    // Pick the biggest feasible improvement, excluding every existing holder.
    int bestGap = 1, first = -1;
    std::string from, to;
    if (wanted > 0) {
        for (int s = 0; s < kTotalSlots; ++s) {
            const auto& si = map.at(s);
            if (si.state != SlotState::Active || states.at(si.primary) != NodeState::Ready) continue;
            if (s && si == map.at(s - 1)) continue;
            const auto dest = leastLoaded(rCounts, &si);
            if (dest.empty()) continue;
            for (const auto& id : si.replicas) {
                const int delta = rCounts.at(id) - rCounts.at(dest);
                if (states.at(id) == NodeState::Ready && delta > bestGap) {
                    first = s;
                    bestGap = delta;
                    from = id;
                    to = dest;
                }
            }
        }
    }
    if (first < 0) return false;
    auto copies = map.at(first).replicas;
    std::replace(copies.begin(), copies.end(), from, to);
    return plan(first, "REBALANCE", to, map.at(first).primary, copies,
                moveCount(rCounts.at(from), rCounts.at(to), kTotalSlots * wanted));
}

SlotMap buildCommittedMap(const SlotMap& current, const MigrationPlan& plan) {
    SlotMap next = current;
    next.mapVersion = std::max(current.mapVersion + 1, plan.targetMapVersion);
    for (int s : plan.slots) {
        SlotInfo& si = next.at(s);
        si.primary = plan.newPrimary;
        si.replicas = plan.newReplicas;
        si.ownerEpoch = std::max(si.ownerEpoch + 1, plan.newEpoch);
        si.state = SlotState::Active;
    }
    return next;
}

} // namespace kv
