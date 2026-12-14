#include "coordinator.h"

#include <algorithm>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <set>
#include <sstream>

namespace kv {

Coordinator::Coordinator(CoordinatorConfig config) : config_(std::move(config)) {}

bool Coordinator::init(std::string& error) {
    if (config_.replicas < 0 || config_.replicas >= kTotalSlots ||
        (config_.expectedInitialNodes && static_cast<size_t>(config_.replicas) >= config_.expectedInitialNodes)) {
        error = "replicas must be nonnegative and smaller than the initial node count";
        return false;
    }
    if (config_.metaFile.empty()) {
        if (config_.requireMeta) error = "--require-meta needs --meta-file";
        return !config_.requireMeta;
    }
    std::error_code ec;
    if (std::filesystem::exists(config_.metaFile, ec)) return loadMetadata(error);
    std::lock_guard<std::mutex> lock(mutex_);
    if (ec || config_.requireMeta) {
        metadataBlocked_ = true;
        metadataError_ = (ec ? "METADATA_UNREADABLE: " : "METADATA_MISSING: ") + config_.metaFile;
    } else if (saveMetadataLocked()) {
        return true;
    }
    error = metadataError_;
    return false;
}

void Coordinator::start() {
    std::lock_guard<std::mutex> lock(mutex_);
    stopping_ = false;
    thread_ = std::thread([this] { loop(); });
}

void Coordinator::stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) return;
        stopping_ = true;
    }
    wake_.notify_all();
    stateChanged_.notify_all();
    if (thread_.joinable()) thread_.join();
}

bool Coordinator::isMetadataBlocked() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return metadataBlocked_;
}

SlotMap Coordinator::currentMap() {
    std::lock_guard<std::mutex> lock(mutex_);
    return slotMap_;
}

std::vector<CompletedMigration> Coordinator::recentTransfers() {
    std::lock_guard<std::mutex> lock(mutex_);
    return history_;
}

bool Coordinator::setFaultInject(const std::string& kind) {
    std::lock_guard<std::mutex> lock(mutex_);
    faultInject_ = kind;
    return true;
}

std::vector<ReadyEndpoint> Coordinator::readyEndpoints() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<ReadyEndpoint> out;
    if (metadataBlocked_) return out;
    for (const auto& [id, m] : members_) {
        if (m.state == NodeState::Ready && m.lbHealthy) {
            out.push_back({m.id, m.address, m.incarnation});
        }
    }
    if (out.empty()) {
        // Fallback to any Ready node even if a transient LB error flipped lbHealthy.
        for (const auto& [id, m] : members_) {
            if (m.state == NodeState::Ready) out.push_back({m.id, m.address, m.incarnation});
        }
    }
    return out;
}

void Coordinator::reportIoFailure(const std::string& nodeId, uint64_t incarnation) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = members_.find(nodeId);
    if (it == members_.end() || it->second.incarnation != incarnation) return;
    it->second.lbHealthy = false;
}

bool Coordinator::isClusterDegradedLocked() const {
    if (slotMap_.mapVersion == 0) return false;

    for (int s = 0; s < kTotalSlots; ++s) {
        const SlotInfo& si = slotMap_.at(s);
        if (si.state == SlotState::Unavailable) return true;
        if (static_cast<int>(si.replicas.size()) < config_.replicas) return true;
    }
    return false;
}

rpc::Reply Coordinator::metadataFailureLocked() const {
    return rpc::Reply::failure("COORDINATOR_METADATA_ERROR: " + metadataError_);
}

bool Coordinator::saveMetadataLocked() {
    if (metadataBlocked_) return false;
    if (config_.metaFile.empty()) return true;
    std::ostringstream body;
    body << "mapVersion " << slotMap_.mapVersion << "\n";
    body << "replicas " << config_.replicas << "\n";
    body << "nextTransferSeq " << nextTransferSeq_ << "\n";
    body << "hasActiveMigration " << (hasActiveMigration_ ? 1 : 0) << "\n";
    if (hasActiveMigration_) {
        body << "txId " << activeMigration_.transferId << "\n";
        body << "txKind " << activeMigration_.kind << "\n";
        body << "txSource " << activeMigration_.source << "\n";
        body << "txTarget " << (activeMigration_.target.empty() ? "-" : activeMigration_.target) << "\n";
        body << "txNewPrimary " << activeMigration_.newPrimary << "\n";
        body << "txNewReplica " << (activeMigration_.newReplicas.empty() ? "-" : encodeReplicas(activeMigration_.newReplicas)) << "\n";
        body << "txNewEpoch " << activeMigration_.newEpoch << "\n";
        body << "txBaseVer " << activeMigration_.baseMapVersion << "\n";
        body << "txTargetVer " << activeMigration_.targetMapVersion << "\n";
        body << "txPhase " << toString(activeMigration_.phase) << "\n";
        body << "txSlots " << encodeSlotRanges(activeMigration_.slots) << "\n";
    }
    body << "memberCount " << members_.size() << "\n";
    for (const auto& [_, m] : members_) {
        body << "member " << m.id << " " << m.address << " " << m.incarnation << " " << toString(m.state) << "\n";
    }
    const std::vector<std::string> mapTokens = slotMap_.serialize();
    body << "slotMapTokens " << mapTokens.size() << "\n";
    for (const std::string& tok : mapTokens) {
        body << (tok.empty() ? "-" : tok) << "\n";
    }
    // Optional trailer keeps older metadata readable and the RPC map unchanged.
    for (const auto& [id, m] : members_) {
        if (m.retainedSlots.none()) continue;
        std::vector<int> slots;
        for (int s = 0; s < kTotalSlots; ++s)
            if (m.retainedSlots.test(s)) slots.push_back(s);
        body << "retained " << id << " " << encodeSlotRanges(slots) << "\n";
    }

    const std::string bodyStr = body.str();
    const std::string sum = hex64(fnv1a(bodyStr));
    const std::string tmpPath = config_.metaFile + ".tmp";
    std::ofstream f(tmpPath, std::ios::trunc);
    f << "GKVCOORD1\nchecksum " << sum << "\n" << bodyStr;
    f.close();
    if (f && std::rename(tmpPath.c_str(), config_.metaFile.c_str()) == 0) return true;
    // Keep the last complete file intact. No further leases, routing or
    // decisions are safe until the coordinator is restarted from metadata.
    metadataBlocked_ = true;
    metadataError_ = "METADATA_WRITE_FAILED: " + config_.metaFile;
    if (config_.log) std::fprintf(stderr, "coord: %s\n", metadataError_.c_str());
    stateChanged_.notify_all();
    return false;
}

bool Coordinator::loadMetadata(std::string& error) {
    std::ifstream f(config_.metaFile);
    if (!f) {
        std::lock_guard<std::mutex> lock(mutex_);
        metadataBlocked_ = true;
        metadataError_ = "METADATA_UNREADABLE";
        error = metadataError_;
        return false;
    }
    std::string magic, sumLabel, expectedSum;
    if (!std::getline(f, magic) || magic != "GKVCOORD1" || !(f >> sumLabel >> expectedSum) ||
        sumLabel != "checksum") {
        std::lock_guard<std::mutex> lock(mutex_);
        metadataBlocked_ = true;
        metadataError_ = "METADATA_CORRUPT: bad header";
        error = metadataError_;
        return false;
    }
    std::string dummy;
    std::getline(f, dummy); // consume end of checksum line
    std::ostringstream rest;
    rest << f.rdbuf();
    const std::string bodyStr = rest.str();
    if (hex64(fnv1a(bodyStr)) != expectedSum) {
        std::lock_guard<std::mutex> lock(mutex_);
        metadataBlocked_ = true;
        metadataError_ = "METADATA_CORRUPT: checksum mismatch";
        error = metadataError_;
        return false;
    }

    std::istringstream in(bodyStr);
    std::string k;
    uint64_t mapVer = 0, nextSeq = 1;
    int replicas = 1, hasTx = 0;
    if (!(in >> k >> mapVer) || k != "mapVersion" || !(in >> k >> replicas) || k != "replicas" ||
        replicas < 0 || replicas >= kTotalSlots || !(in >> k >> nextSeq) || k != "nextTransferSeq" || !(in >> k >> hasTx) || k != "hasActiveMigration") {
        std::lock_guard<std::mutex> lock(mutex_);
        metadataBlocked_ = true;
        metadataError_ = "METADATA_CORRUPT: bad fields";
        error = metadataError_;
        return false;
    }

    MigrationPlan tx;
    if (hasTx == 1) {
        std::string newRep, phaseStr, slotsStr;
        if (!(in >> k >> tx.transferId) || !(in >> k >> tx.kind) || !(in >> k >> tx.source) ||
            !(in >> k >> tx.target) || !(in >> k >> tx.newPrimary) || !(in >> k >> newRep) ||
            !(in >> k >> tx.newEpoch) || !(in >> k >> tx.baseMapVersion) || !(in >> k >> tx.targetMapVersion) ||
            !(in >> k >> phaseStr) || !(in >> k >> slotsStr) || !parseMigrationPhase(phaseStr, tx.phase) ||
            !decodeSlotRanges(slotsStr, tx.slots)) {
            std::lock_guard<std::mutex> lock(mutex_);
            metadataBlocked_ = true;
            metadataError_ = "METADATA_CORRUPT: bad migration block";
            error = metadataError_;
            return false;
        }
        if (newRep != "-") tx.newReplicas = split(newRep, ',');
        if (tx.target == "-") tx.target.clear();
    }

    size_t memberCount = 0;
    if (!(in >> k >> memberCount) || k != "memberCount") {
        std::lock_guard<std::mutex> lock(mutex_);
        metadataBlocked_ = true;
        metadataError_ = "METADATA_CORRUPT: bad memberCount";
        error = metadataError_;
        return false;
    }
    std::map<std::string, MemberRecord> loadedMembers;
    const int64_t now = steadyMs();
    const int64_t waitUntil = now + config_.leaseMs + config_.clockMarginMs;
    for (size_t i = 0; i < memberCount; ++i) {
        MemberRecord m;
        std::string stateStr;
        if (!(in >> k >> m.id >> m.address >> m.incarnation >> stateStr) || k != "member" ||
            !parseNodeState(stateStr, m.state)) {
            std::lock_guard<std::mutex> lock(mutex_);
            metadataBlocked_ = true;
            metadataError_ = "METADATA_CORRUPT: bad member record";
            error = metadataError_;
            return false;
        }
        m.lastSeenSteadyMs = now;
        m.leaseUntilSteadyMs = waitUntil;
        m.retired = m.state == NodeState::Leaving;
        if (m.state == NodeState::Ready) m.state = NodeState::Suspect;
        loadedMembers[m.id] = m;
    }

    size_t tokCount = 0;
    if (!(in >> k >> tokCount) || k != "slotMapTokens") {
        std::lock_guard<std::mutex> lock(mutex_);
        metadataBlocked_ = true;
        metadataError_ = "METADATA_CORRUPT: bad slotMapTokens";
        error = metadataError_;
        return false;
    }
    std::vector<std::string> tokens(tokCount);
    for (size_t i = 0; i < tokCount; ++i) {
        if (!(in >> tokens[i])) {
            std::lock_guard<std::mutex> lock(mutex_);
            metadataBlocked_ = true;
            metadataError_ = "METADATA_CORRUPT: truncated slotMap";
            error = metadataError_;
            return false;
        }
        if (tokens[i] == "-") tokens[i].clear();
    }
    SlotMap loadedMap;
    if (mapVer > 0 && !SlotMap::deserialize(tokens, 0, loadedMap)) {
        std::lock_guard<std::mutex> lock(mutex_);
        metadataBlocked_ = true;
        metadataError_ = "METADATA_CORRUPT: invalid slotMap";
        error = metadataError_;
        return false;
    }
    while (in >> k) {
        std::string id, ranges;
        std::vector<int> slots;
        if (k != "retained" || !(in >> id >> ranges) || !loadedMembers.count(id) ||
            !decodeSlotRanges(ranges, slots)) {
            std::lock_guard<std::mutex> lock(mutex_);
            metadataBlocked_ = true;
            metadataError_ = error = "METADATA_CORRUPT: invalid retained slots";
            return false;
        }
        for (int s : slots) loadedMembers.at(id).retainedSlots.set(s);
    }

    std::lock_guard<std::mutex> lock(mutex_);
    config_.replicas = replicas;
    nextTransferSeq_ = nextSeq;
    members_ = std::move(loadedMembers);
    slotMap_ = std::move(loadedMap);
    hasActiveMigration_ = (hasTx == 1);
    activeMigration_ = tx;
    recoveringUntilSteadyMs_ = waitUntil;
    if (config_.log) {
        std::fprintf(stderr, "coord: restored metadata mapVersion=%llu, %zu members, waiting %d ms for old leases\n",
                     static_cast<unsigned long long>(slotMap_.mapVersion), members_.size(),
                     config_.leaseMs + config_.clockMarginMs);
    }
    return true;
}

void Coordinator::maybeBootstrapLocked() {
    if (slotMap_.mapVersion != 0) return;
    const size_t minNeeded = std::max(config_.expectedInitialNodes, static_cast<size_t>(config_.replicas + 1));
    if (members_.size() < minNeeded) return;
    std::vector<std::pair<std::string, std::string>> initial;
    for (const auto& [id, m] : members_) initial.emplace_back(id, m.address);
    slotMap_ = SlotMap::createInitial(initial, config_.replicas);
    for (auto& [_, m] : members_) {
        if (m.state == NodeState::Joining) m.state = NodeState::Recovering;
    }
    if (config_.log) {
        std::fprintf(stderr, "coord: bootstrapped SlotMap v%llu with %zu nodes\n",
                     static_cast<unsigned long long>(slotMap_.mapVersion), initial.size());
    }
}

void Coordinator::triggerFailoverLocked(const std::string& deadId, bool markDown) {
    if (slotMap_.mapVersion == 0) return;
    auto& member = members_.at(deadId);
    if (!markDown) member.retainedSlots.reset(); // new incarnation, empty RAM
    bool changed = false;
    for (int s = 0; s < kTotalSlots; ++s) {
        SlotInfo& si = slotMap_.at(s);
        if (!si.holds(deadId)) continue;
        changed = true;
        // UNAVAILABLE retains the identities of the processes which may still
        // have RAM. A new incarnation is never evidence that the data survived.
        if (si.state == SlotState::Active && si.primary == deadId) {
            auto next = std::find_if(si.replicas.begin(), si.replicas.end(), [&](const auto& id) {
                const auto it = members_.find(id);
                return it != members_.end() && it->second.state == NodeState::Ready &&
                       it->second.leaseUntilSteadyMs > steadyMs();
            });
            if (next == si.replicas.end()) {
                si.state = SlotState::Unavailable;
                // A replica can expire before its primary. Only when there is
                // no active owner may a previous holder recover from its RAM.
                for (auto& [id, m] : members_) {
                    if (!m.retainedSlots.test(s)) continue;
                    if (!si.holds(id)) si.replicas.push_back(id);
                    m.retainedSlots.reset(s);
                }
            } else {
                si.primary = *next;
                si.replicas.erase(next);
                ++si.ownerEpoch;
            }
        } else if (si.state == SlotState::Active) {
            // A fast restart can precede failure detection. READY only means
            // the new process can serve requests. REPAIR must copy and verify
            // the slot before this ID is eligible for promotion again.
            si.replicas.erase(std::remove(si.replicas.begin(), si.replicas.end(), deadId), si.replicas.end());
            ++si.ownerEpoch;
        }
        if (markDown && si.state == SlotState::Active && !si.holds(deadId))
            member.retainedSlots.set(s);
        if (si.state == SlotState::Unavailable && !markDown) {
            if (si.primary == deadId) si.primary.clear();
            si.replicas.erase(std::remove(si.replicas.begin(), si.replicas.end(), deadId), si.replicas.end());
        }
    }
    if (markDown && member.state != NodeState::Down) {
        member.state = NodeState::Down;
        member.lbHealthy = false;
        member.retired = false; // a failed drain must still allow recovery
        member.downSinceSteadyMs = steadyMs();
        downSince_[deadId] = member.downSinceSteadyMs;
        changed = true;
    }
    if (changed) {
        slotMap_.mapVersion++;
        // A restart is persisted together with the new incarnation in join.
        if (markDown && !saveMetadataLocked()) return;
        if (config_.log) {
            std::fprintf(stderr, "coord: failover for %s -> mapVersion=%llu (%s)\n", deadId.c_str(),
                         static_cast<unsigned long long>(slotMap_.mapVersion),
                         isClusterDegradedLocked() ? "DEGRADED" : "OK");
        }
    }
}

rpc::Reply Coordinator::handleJoin(const rpc::Strings& args) {
    // args: nodeId, address, incarnation, protocolVersion
    if (args.size() != 4) return rpc::Reply::failure("bad join args");
    const std::string& nodeId = args[0];
    if (nodeId.empty() || nodeId == "-" || nodeId.find_first_of(", \t\r\n") != std::string::npos)
        return rpc::Reply::failure("invalid node ID");
    const std::string& addr = args[1];
    uint64_t inc = 0;
    long long proto = 0;
    if (!parseU64(args[2], inc) || !parseInt(args[3], proto)) return rpc::Reply::failure("bad join numbers");
    if (proto != kProtocolVersion) return rpc::Reply::failure("PROTOCOL_MISMATCH");

    bool needProbeOld = false;
    std::string oldAddr;
    uint64_t oldInc = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (metadataBlocked_) return metadataFailureLocked();
        const auto it = members_.find(nodeId);
        if (it != members_.end() && it->second.incarnation != inc && it->second.state != NodeState::Down) {
            needProbeOld = true;
            oldAddr = it->second.address;
            oldInc = it->second.incarnation;
        }
    }

    if (needProbeOld) {
        const rpc::Reply p = rpc::Client(oldAddr, 300).call("ping");
        if (p.ok && p.values.size() >= 2) {
            uint64_t liveInc = 0;
            if (parseU64(p.values[1], liveInc) && liveInc == oldInc) {
                return rpc::Reply::failure("DUPLICATE_NODE_ID: " + nodeId + " is active at " + oldAddr);
            }
        }
    }

    SlotMap mapSnapshot;
    NodeState assignedState = NodeState::Joining;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (metadataBlocked_) return metadataFailureLocked();
        const int64_t now = steadyMs();
        auto it = members_.find(nodeId);
        if (it != members_.end()) {
            const bool isRestart = (it->second.incarnation != inc);
            if (isRestart && slotMap_.mapVersion > 0) {
                // Old process lost RAM: fail over any primary/replica slots still pointing to it.
                triggerFailoverLocked(nodeId, false);
            }
            it->second.address = addr;
            it->second.incarnation = inc;
            it->second.consecutiveFailures = 0;
            it->second.lastSeenSteadyMs = now;
            it->second.lbHealthy = true;
            it->second.retired = false;
            it->second.state = (slotMap_.mapVersion == 0) ? NodeState::Joining : NodeState::Recovering;
            downSince_.erase(nodeId);
            if (slotMap_.mapVersion > 0) {
                slotMap_.nodeAddrs[nodeId] = addr;
                slotMap_.mapVersion++;
            }
        } else {
            MemberRecord m;
            m.id = nodeId;
            m.address = addr;
            m.incarnation = inc;
            m.state = (slotMap_.mapVersion == 0) ? NodeState::Joining : NodeState::Recovering;
            m.lastSeenSteadyMs = now;
            members_[nodeId] = m;
            if (slotMap_.mapVersion > 0) {
                slotMap_.nodeAddrs[nodeId] = addr;
                slotMap_.mapVersion++;
            }
        }
        maybeBootstrapLocked();
        if (!saveMetadataLocked()) return metadataFailureLocked();
        assignedState = members_[nodeId].state;
        mapSnapshot = slotMap_;
    }

    rpc::Strings out = {std::to_string(mapSnapshot.mapVersion), std::to_string(config_.leaseMs),
                        toString(assignedState)};
    const rpc::Strings sm = mapSnapshot.serialize();
    out.insert(out.end(), sm.begin(), sm.end());
    stateChanged_.notify_all();
    return rpc::Reply::success(out);
}

// Called only for a validated, live incarnation. Nodes keep their local
// slot data while UNAVAILABLE. A restarted (empty) process has already been
// removed from the candidate list by handleJoin before it can become READY.
bool Coordinator::recoverRetainedSlotsLocked(MemberRecord& member) {
    // Slots still active elsewhere must be repaired via verified transfer.
    const bool hadRetained = member.retainedSlots.any();
    member.retainedSlots.reset();
    bool changed = false;
    for (auto& si : slotMap_.slots) {
        if (si.state != SlotState::Unavailable || !si.holds(member.id)) continue;
        si.primary = member.id;
        si.replicas.clear(); // repair from the recovered owner with verified snapshots
        ++si.ownerEpoch;
        si.state = SlotState::Active;
        changed = true;
    }
    if (changed) ++slotMap_.mapVersion;
    return changed || hadRetained;
}

rpc::Reply Coordinator::handleHeartbeat(const rpc::Strings& args) {
    // args: nodeId, incarnation, localMapVersion
    if (args.size() != 3) return rpc::Reply::failure("bad heartbeat args");
    const std::string& nodeId = args[0];
    uint64_t inc = 0, localVer = 0;
    if (!parseU64(args[1], inc) || !parseU64(args[2], localVer)) return rpc::Reply::failure("bad heartbeat numbers");

    std::lock_guard<std::mutex> lock(mutex_);
    if (metadataBlocked_) return metadataFailureLocked();
    const auto it = members_.find(nodeId);
    if (it == members_.end() || it->second.incarnation != inc) {
        return rpc::Reply::failure("UNKNOWN_INCARNATION");
    }
    MemberRecord& m = it->second;
    if (m.retired && m.state == NodeState::Down) {
        return rpc::Reply::failure("NODE_RETIRED");
    }
    const int64_t now = steadyMs();
    m.lastSeenSteadyMs = now;
    m.consecutiveFailures = 0;
    m.lbHealthy = !m.retired;
    m.ackedMapVersion = std::max(m.ackedMapVersion, localVer);

    // Record liveness during LB recovery without granting a write lease.
    // Otherwise every restored member expires at the end of the same wait.
    if (now < recoveringUntilSteadyMs_ && m.state == NodeState::Suspect)
        m.leaseUntilSteadyMs = now + config_.leaseMs + config_.clockMarginMs;
    if (!m.retired && (m.state == NodeState::Suspect || m.state == NodeState::Down) &&
        now >= recoveringUntilSteadyMs_) {
        downSince_.erase(nodeId);
        m.state = (localVer == slotMap_.mapVersion && slotMap_.mapVersion > 0) ? NodeState::Ready : NodeState::Recovering;
        if (m.state == NodeState::Ready && recoverRetainedSlotsLocked(m) && !saveMetadataLocked())
            return metadataFailureLocked();
    }
    if (m.state == NodeState::Ready && now >= recoveringUntilSteadyMs_) {
        m.leaseUntilSteadyMs = now + config_.leaseMs + config_.clockMarginMs;
    }
    return rpc::Reply::success(
        {std::to_string(slotMap_.mapVersion), std::to_string(config_.leaseMs), toString(m.state)});
}

rpc::Reply Coordinator::handleReady(const rpc::Strings& args) {
    // args: nodeId, incarnation, localMapVersion
    if (args.size() != 3) return rpc::Reply::failure("bad ready args");
    const std::string& nodeId = args[0];
    uint64_t inc = 0, localVer = 0;
    if (!parseU64(args[1], inc) || !parseU64(args[2], localVer)) return rpc::Reply::failure("bad ready numbers");

    std::lock_guard<std::mutex> lock(mutex_);
    if (metadataBlocked_) return metadataFailureLocked();
    const auto it = members_.find(nodeId);
    if (it == members_.end() || it->second.incarnation != inc) {
        return rpc::Reply::failure("UNKNOWN_INCARNATION");
    }
    const int64_t now = steadyMs();
    if (now < recoveringUntilSteadyMs_ || slotMap_.mapVersion == 0 || localVer < slotMap_.mapVersion) {
        return rpc::Reply::success({toString(NodeState::Recovering), std::to_string(config_.leaseMs)});
    }
    if (it->second.state != NodeState::Leaving && it->second.state != NodeState::Down) {
        it->second.state = NodeState::Ready;
        recoverRetainedSlotsLocked(it->second);
        it->second.lbHealthy = true;
        it->second.leaseUntilSteadyMs = now + config_.leaseMs + config_.clockMarginMs;
        downSince_.erase(nodeId);
        if (!saveMetadataLocked()) return metadataFailureLocked();
    }
    stateChanged_.notify_all();
    return rpc::Reply::success({toString(it->second.state), std::to_string(config_.leaseMs)});
}

bool Coordinator::hasSlotsLocked(const MemberRecord& member) const {
    return member.retainedSlots.any() ||
           std::any_of(slotMap_.slots.begin(), slotMap_.slots.end(),
                       [&](const SlotInfo& si) { return si.holds(member.id); });
}

bool Coordinator::retireDrainedMembersLocked() {
    bool changed = false;
    for (auto& [_, m] : members_) {
        if (m.state != NodeState::Leaving || hasSlotsLocked(m)) continue;
        m.state = NodeState::Down;
        m.lbHealthy = false;
        m.downSinceSteadyMs = steadyMs();
        changed = true;
    }
    return changed;
}

rpc::Reply Coordinator::handleLeave(const rpc::Strings& args) {
    if (args.size() != 1) return rpc::Reply::failure("bad leave args");
    const std::string& nodeId = args[0];
    std::unique_lock<std::mutex> lock(mutex_);
    if (metadataBlocked_) return metadataFailureLocked();
    if (stopping_) return rpc::Reply::failure("coordinator stopping");
    const auto it = members_.find(nodeId);
    if (it == members_.end()) return rpc::Reply::failure("unknown node " + nodeId);
    auto& member = it->second;
    if (member.state == NodeState::Down) {
        if (hasSlotsLocked(member)) return rpc::Reply::failure("cannot leave: DOWN node still holds slots");
        return rpc::Reply::success({"DOWN"});
    }
    if (member.state != NodeState::Ready && member.state != NodeState::Leaving)
        return rpc::Reply::failure("cannot leave: node is not ready");
    const bool hasDestination = std::any_of(members_.begin(), members_.end(), [&](const auto& item) {
        return item.first != nodeId && item.second.state == NodeState::Ready;
    });
    if (!hasDestination) return rpc::Reply::failure("cannot leave: no remaining ready node");
    const auto incarnation = member.incarnation;
    member.state = NodeState::Leaving;
    member.lbHealthy = false;
    member.retired = true;
    if (!saveMetadataLocked()) return metadataFailureLocked();
    wake_.notify_all();

    // Success authorizes cluster.sh to stop this process. A failed health
    // check, a replacement incarnation or LB shutdown is not a clean drain.
    const bool done = stateChanged_.wait_for(lock, std::chrono::seconds(30), [&] {
        return stopping_ || metadataBlocked_ || member.incarnation != incarnation ||
               !member.retired || member.state == NodeState::Down;
    });
    if (metadataBlocked_) return metadataFailureLocked();
    if (!done) return rpc::Reply::failure("leave timed out");
    if (stopping_ || member.incarnation != incarnation || !member.retired ||
        member.state != NodeState::Down || hasSlotsLocked(member))
        return rpc::Reply::failure("leave interrupted before drain completed");
    return rpc::Reply::success({"DOWN"});
}

rpc::Reply Coordinator::handleLocate(const rpc::Strings& args) {
    if (args.size() != 1) return rpc::Reply::failure("bad locate args");
    const int slot = slotOf(args[0]);
    std::lock_guard<std::mutex> lock(mutex_);
    if (metadataBlocked_) return metadataFailureLocked();
    if (slotMap_.mapVersion == 0) return rpc::Reply::failure("no slot map");
    return rpc::Reply::success(slotMap_.locate(slot));
}

rpc::Reply Coordinator::handleNodes() {
    std::lock_guard<std::mutex> lock(mutex_);
    rpc::Strings out;
    for (const auto& [_, m] : members_) {
        out.push_back(m.address);
        out.push_back(m.state == NodeState::Ready ? "1" : "0");
    }
    return rpc::Reply::success(out);
}

rpc::Reply Coordinator::handleClusterStatus() {
    std::lock_guard<std::mutex> lock(mutex_);
    const std::string health = metadataBlocked_ ? "BLOCKED" : (isClusterDegradedLocked() ? "DEGRADED" : "OK");
    const std::map<std::string, int> pCounts = slotMap_.primaryCounts();
    const std::map<std::string, int> rCounts = slotMap_.replicaCounts();
    const int64_t now = steadyMs();
    rpc::Strings out = {health, std::to_string(slotMap_.mapVersion), std::to_string(config_.replicas),
                        std::to_string(members_.size())};
    for (const auto& [id, m] : members_) {
        const int p = pCounts.count(id) ? pCounts.at(id) : 0;
        const int r = rCounts.count(id) ? rCounts.at(id) : 0;
        const int64_t rem = std::max<int64_t>(0, m.leaseUntilSteadyMs - now);
        out.insert(out.end(), {id, m.address, std::to_string(m.incarnation), toString(m.state), std::to_string(p),
                               std::to_string(r), std::to_string(rem)});
    }
    return rpc::Reply::success(out);
}

rpc::Reply Coordinator::handleTransferStatus() {
    std::lock_guard<std::mutex> lock(mutex_);
    rpc::Strings out;
    if (hasActiveMigration_) {
        out.insert(out.end(), {"ACTIVE", activeMigration_.transferId, activeMigration_.kind,
                               activeMigration_.source, activeMigration_.target,
                               std::to_string(activeMigration_.slots.size()), toString(activeMigration_.phase)});
    } else {
        out.insert(out.end(), {"IDLE", "", "", "", "", "0", "NONE"});
    }
    out.push_back(std::to_string(history_.size()));
    for (const auto& h : history_) {
        out.insert(out.end(), {h.transferId, h.kind, h.source, h.target, std::to_string(h.slotCount),
                               std::to_string(h.entryCount), std::to_string(h.bytesTransferred),
                               std::to_string(h.durationMs), h.outcome});
    }
    return rpc::Reply::success(out);
}

rpc::Reply Coordinator::handle(const std::string& method, const rpc::Strings& args) {
    if (method == "join") return handleJoin(args);
    if (method == "heartbeat" || method == "renew-lease") return handleHeartbeat(args);
    if (method == "ready") return handleReady(args);
    if (method == "leave") return handleLeave(args);
    if (method == "get-map") {
        std::lock_guard<std::mutex> lock(mutex_);
        if (metadataBlocked_) return metadataFailureLocked();
        if (slotMap_.mapVersion == 0) return rpc::Reply::failure("no slot map");
        return rpc::Reply::success(slotMap_.serialize());
    }
    if (method == "locate") return handleLocate(args);
    if (method == "nodes") return handleNodes();
    if (method == "cluster-status") return handleClusterStatus();
    if (method == "transfer-status") return handleTransferStatus();
    return rpc::Reply::failure("unknown coordinator method: " + method);
}

// --- Background Coordinator Loop ------------------------------------------------

void Coordinator::loop() {
    const int tickMs = std::min(config_.checkMs, 200);
    std::unique_lock<std::mutex> lock(mutex_);
    int64_t lastProbeMs = 0;

    while (!stopping_) {
        const bool blocked = metadataBlocked_;
        const bool hasCommitted = hasActiveMigration_ && activeMigration_.phase == MigrationPhase::Committed;
        const bool hasPendingAbort = hasActiveMigration_ && activeMigration_.phase != MigrationPhase::Committed;
        lock.unlock();

        if (!blocked) {
            const int64_t now = steadyMs();
            if (now - lastProbeMs >= config_.checkMs) {
                probeHealth();
                lastProbeMs = steadyMs();
            }
            checkSuspectExpiries();
            if (hasCommitted) {
                finishCommit();
            } else if (hasPendingAbort) {
                MigrationPlan plan;
                {
                    std::lock_guard<std::mutex> g(mutex_);
                    plan = activeMigration_;
                    hasActiveMigration_ = false;
                    saveMetadataLocked();
                }
                const SlotMap m = currentMap();
                if (!m.addressOf(plan.source).empty()) rpc::Client(m.addressOf(plan.source), 500).call("abort", {plan.transferId});
                if (!m.addressOf(plan.target).empty()) rpc::Client(m.addressOf(plan.target), 500).call("abort", {plan.transferId});
            }
            bool didMigrate = false;
            do {
                didMigrate = runNextMigrationStep();
                if (didMigrate) checkSuspectExpiries();
                std::lock_guard<std::mutex> g(mutex_);
                if (stopping_ || metadataBlocked_) break;
            } while (didMigrate);
        }

        lock.lock();
        wake_.wait_for(lock, std::chrono::milliseconds(tickMs), [this] { return stopping_; });
    }
}

void Coordinator::probeHealth() {
    std::vector<std::pair<std::string, std::string>> toProbe;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& [id, m] : members_) {
            if (m.state != NodeState::Down && m.state != NodeState::Joining) {
                toProbe.emplace_back(id, m.address);
            }
        }
    }

    for (const auto& [id, addr] : toProbe) {
        const rpc::Reply r = rpc::Client(addr, config_.timeoutMs).call("ping");
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = members_.find(id);
        if (it == members_.end() || it->second.state == NodeState::Down) continue;
        uint64_t replyInc = 0;
        const bool okInc = r.ok && r.values.size() >= 2 && parseU64(r.values[1], replyInc) &&
                           replyInc == it->second.incarnation;
        if (okInc) {
            it->second.consecutiveFailures = 0;
            it->second.lastSeenSteadyMs = steadyMs();
            if (it->second.state == NodeState::Ready) it->second.lbHealthy = true;
        } else {
            it->second.consecutiveFailures++;
            it->second.lbHealthy = false;
            if (it->second.consecutiveFailures >= config_.suspectFailures &&
                it->second.state != NodeState::Suspect) {
                it->second.state = NodeState::Suspect;
                if (config_.log) {
                    std::fprintf(stderr, "coord: node %s is SUSPECT (%d failures)\n", id.c_str(),
                                 it->second.consecutiveFailures);
                }
            }
        }
    }
}

void Coordinator::checkSuspectExpiries() {
    SlotMap updated;
    bool didFailover = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const int64_t now = steadyMs();
        if (metadataBlocked_ || now < recoveringUntilSteadyMs_) return;
        std::vector<std::string> expired;
        for (const auto& [id, m] : members_) {
            // A process that died before READY never received a lease. Once
            // probes make it SUSPECT, a zero deadline is already expired.
            if ((m.state == NodeState::Suspect || m.state == NodeState::Ready) &&
                now > m.leaseUntilSteadyMs) {
                expired.push_back(id);
            }
        }
        for (const std::string& id : expired) {
            triggerFailoverLocked(id, true);
            if (metadataBlocked_) return;
            didFailover = true;
        }
        if (didFailover) {
            updated = slotMap_;
            stateChanged_.notify_all();
        }
    }
    if (didFailover) broadcastMap(updated);
}

void Coordinator::broadcastMap(const SlotMap& map) {
    if (map.mapVersion == 0) return;
    std::vector<std::string> addrs;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& [_, m] : members_) {
            if (m.state != NodeState::Down) addrs.push_back(m.address);
        }
    }
    const rpc::Strings payload = map.serialize();
    for (const std::string& addr : addrs) {
        rpc::Client(addr, 500).call("set-map", payload);
    }
}

bool Coordinator::runNextMigrationStep() {
    MigrationPlan plan;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_ || metadataBlocked_ || hasActiveMigration_ || slotMap_.mapVersion == 0) return false;
        if (steadyMs() < recoveringUntilSteadyMs_) return false;
        std::map<std::string, NodeState> states;
        for (const auto& [id, m] : members_) states[id] = m.state;
        if (!planNextMigration(slotMap_, states, downSince_, steadyMs(), config_.rebalanceDelayMs, config_.replicas,
                               config_.migrationBatchSlots, nextTransferSeq_, plan)) {
            if (retireDrainedMembersLocked() && saveMetadataLocked()) stateChanged_.notify_all();
            return false;
        }
        nextTransferSeq_++;
        plan.startedSteadyMs = steadyMs();
        plan.phase = MigrationPhase::Plan;
        activeMigration_ = plan;
        hasActiveMigration_ = true;
        if (!saveMetadataLocked()) return false;
    }
    return executeMigration(plan);
}

bool Coordinator::executeMigration(MigrationPlan plan) {
    const std::string slotsText = encodeSlotRanges(plan.slots);
    std::string sourceAddr, targetAddr;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        sourceAddr = slotMap_.addressOf(plan.source);
        targetAddr = slotMap_.addressOf(plan.target);
    }

    auto abortAndRecord = [&](const std::string& reason) {
        if (!sourceAddr.empty()) rpc::Client(sourceAddr, 1000).call("abort", {plan.transferId});
        if (!targetAddr.empty()) rpc::Client(targetAddr, 1000).call("abort", {plan.transferId});
        std::lock_guard<std::mutex> lock(mutex_);
        hasActiveMigration_ = false;
        history_.push_back({plan.transferId, plan.kind, plan.source, plan.target, plan.slots.size(),
                            plan.entryCount, plan.bytesTransferred, steadyMs() - plan.startedSteadyMs,
                            "ABORTED:" + reason});
        if (history_.size() > 50) history_.erase(history_.begin());
        saveMetadataLocked();
        if (config_.log) {
            std::fprintf(stderr, "coord: migration %s aborted (%s)\n", plan.transferId.c_str(), reason.c_str());
        }
    };

    // Special degenerate case: leaving replica when no other Ready node exists to hold replica.
    if (plan.target.empty()) {
        SlotMap committed;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (slotMap_.mapVersion != plan.baseMapVersion) return false;
            committed = buildCommittedMap(slotMap_, plan);
            slotMap_ = committed;
            hasActiveMigration_ = false;
            history_.push_back({plan.transferId, plan.kind, plan.source, "-", plan.slots.size(), 0, 0,
                                steadyMs() - plan.startedSteadyMs, "COMMITTED"});
            if (!saveMetadataLocked()) return false;
        }
        broadcastMap(committed);
        return true;
    }

    // Step 2: Prepare (pause writes on source for these slots, capture snapshot).
    const rpc::Reply prep = rpc::Client(sourceAddr, 3000).call(
        "prepare", {plan.transferId, std::to_string(plan.baseMapVersion), slotsText, std::to_string(plan.newEpoch)});
    if (!prep.ok || prep.values.size() < 2) {
        abortAndRecord("prepare failed: " + prep.error);
        return false;
    }
    uint64_t expectedCount = 0;
    parseU64(prep.values[0], expectedCount);
    plan.entryCount = static_cast<size_t>(expectedCount);
    plan.expectedDigest = prep.values[1];
    bool persisted = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        activeMigration_.phase = MigrationPhase::Prepared;
        activeMigration_.entryCount = plan.entryCount;
        activeMigration_.expectedDigest = plan.expectedDigest;
        persisted = saveMetadataLocked();
    }
    if (!persisted) {
        abortAndRecord("metadata write failed");
        return false;
    }

    // Step 3: Copy batches from source to target staging.
    const rpc::Reply push = rpc::Client(sourceAddr, 30000).call(
        "push-transfer", {plan.transferId, targetAddr, std::to_string(config_.migrationBatchBytes)});
    if (!push.ok || push.values.size() < 2) {
        abortAndRecord("copy failed: " + push.error);
        return false;
    }
    uint64_t bytes = 0;
    parseU64(push.values[1], bytes);
    plan.bytesTransferred = static_cast<size_t>(bytes);

    // Step 4: Verify count and digest on target staging.
    const rpc::Reply ver = rpc::Client(targetAddr, 3000).call(
        "verify", {plan.transferId, std::to_string(plan.entryCount), plan.expectedDigest});
    if (!ver.ok) {
        abortAndRecord("verify failed: " + ver.error);
        return false;
    }
    bool injectAbort = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (faultInject_ == "abort_before_commit") {
            faultInject_.clear();
            injectAbort = true;
        } else {
            activeMigration_.phase = MigrationPhase::Verified;
            activeMigration_.bytesTransferred = plan.bytesTransferred;
            persisted = saveMetadataLocked();
        }
    }
    if (injectAbort || !persisted) {
        abortAndRecord(injectAbort ? "fault_injected" : "metadata write failed");
        return false;
    }

    // Install the verified snapshot on the target under the OLD map. No new
    // primary may accept writes until the coordinator publishes the decision.
    bool dropTarget = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (faultInject_ == "reject_install") {
            dropTarget = true;
            faultInject_.clear();
        }
    }
    const auto installed = dropTarget ? rpc::Reply::failure("injected target failure") :
        rpc::Client(targetAddr, 3000).call("install-transfer",
            {plan.transferId, std::to_string(plan.baseMapVersion), std::to_string(plan.entryCount),
             plan.expectedDigest});
    if (!installed.ok || installed.values != rpc::Strings{plan.transferId}) {
        abortAndRecord("install failed: " + installed.error);
        return false;
    }

    bool decided = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto& src = members_.at(plan.source);
        const auto& dst = members_.at(plan.target);
        if (slotMap_.mapVersion == plan.baseMapVersion && dst.state == NodeState::Ready &&
            (src.state == NodeState::Ready || src.state == NodeState::Leaving)) {
            auto next = buildCommittedMap(slotMap_, plan);
            std::swap(slotMap_, next);
            // Once fully repaired, the verified placement supersedes any
            // older copies kept only for recovery during the outage.
            if (static_cast<int>(plan.newReplicas.size()) == config_.replicas) {
                for (auto& [_, m] : members_) {
                    if (m.retainedSlots.any())
                        for (int slot : plan.slots) m.retainedSlots.reset(slot);
                }
            }
            activeMigration_.phase = MigrationPhase::Committed;
            if (saveMetadataLocked()) {
                decided = true;
            } else {
                std::swap(slotMap_, next);
                activeMigration_.phase = MigrationPhase::Verified;
            }
        }
    }
    if (!decided) {
        abortAndRecord("map changed, member unavailable or decision not persisted");
        return false;
    }
    return finishCommit();
}

// A durable decision is never rolled back. Replay both acknowledgements after
// lost replies or LB restart. Until then keep the transaction active.
bool Coordinator::finishCommit() {
    MigrationPlan plan;
    SlotMap committed;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (metadataBlocked_ || !hasActiveMigration_ || activeMigration_.phase != MigrationPhase::Committed) return false;
        plan = activeMigration_;
        committed = slotMap_;

    }
    rpc::Strings args = {plan.transferId};
    const auto tokens = committed.serialize();
    args.insert(args.end(), tokens.begin(), tokens.end());
    for (const std::string& id : {plan.target, plan.source}) {
        auto ack = rpc::Client(committed.addressOf(id), 3000).call("commit", args);
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (id == plan.target && faultInject_ == "hold_commit")
                ack = rpc::Reply::failure("simulated lost commit response");
        }
        if (!ack.ok || ack.values != rpc::Strings{std::to_string(committed.mapVersion)}) {
            // A node declared DOWN has lost its lease. Leave its data intact
            // and let normal failover/repair use the surviving holders.
            std::lock_guard<std::mutex> lock(mutex_);
            if (members_.at(id).state != NodeState::Down) return false;
            for (int slot : plan.slots)
                if (slotMap_.at(slot).holds(id)) return false;
        }
    }
    broadcastMap(committed);

    // set-map quarantines obsolete copies. Only release them after both acks,
    // and only if the node still sees the same map and no longer owns the slot.
    const auto range = encodeSlotRanges(plan.slots);
    for (const auto& [id, addr] : committed.nodeAddrs) {
        if (committed.at(plan.slots.front()).holds(id)) continue;
        bool ready = false;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ready = members_.at(id).state == NodeState::Ready || members_.at(id).state == NodeState::Leaving;
        }
        if (ready) rpc::Client(addr, 500).call("cleanup-slots", {range, std::to_string(committed.mapVersion)});
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (slotMap_.mapVersion != committed.mapVersion) return false;
        hasActiveMigration_ = false;
        const int64_t dur = plan.startedSteadyMs ? steadyMs() - plan.startedSteadyMs : 0;
        history_.push_back({plan.transferId, plan.kind, plan.source, plan.target, plan.slots.size(),
                            plan.entryCount, plan.bytesTransferred, dur, "COMMITTED"});
        if (history_.size() > 50) history_.erase(history_.begin());
        retireDrainedMembersLocked();
        if (!saveMetadataLocked()) return false;
        stateChanged_.notify_all();
        if (config_.log) {
            std::fprintf(stderr, "coord: %s %s %s->%s slots=%zu entries=%zu bytes=%zu in %lld ms\n",
                         plan.transferId.c_str(), plan.kind.c_str(), plan.source.c_str(), plan.target.c_str(),
                         plan.slots.size(), plan.entryCount, plan.bytesTransferred,
                         static_cast<long long>(dur));
        }
    }
    return true;
}

} // namespace kv
