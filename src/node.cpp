#include "node.h"

#include <unistd.h>

#include <algorithm>
#include <random>

namespace kv {

namespace {

std::mt19937_64& rng() {
    thread_local std::mt19937_64 gen(std::random_device{}());
    return gen;
}

uint64_t makeIncarnation() {
    std::random_device rd;
    const uint64_t r = (static_cast<uint64_t>(rd()) << 32) ^ static_cast<uint64_t>(rd());
    const uint64_t t = static_cast<uint64_t>(steadyMs()) ^ (static_cast<uint64_t>(::getpid()) << 16);
    const uint64_t v = r ^ (t * 0x9e3779b97f4a7c15ULL);
    return v == 0 ? 1 : v;
}

rpc::Client& clientFor(std::unordered_map<std::string, rpc::Client>& clients, const std::string& peer, int timeoutMs) {
    const std::string key = peer + "/" + std::to_string(timeoutMs);
    auto it = clients.find(key);
    if (it == clients.end()) it = clients.emplace(key, rpc::Client(peer, timeoutMs)).first;
    return it->second;
}

} // namespace

Node::Node(NodeConfig config) : config_(std::move(config)), incarnation_(makeIncarnation()) {
    if (config_.mode == ClusterMode::Dynamic) {
        slotData_.resize(kTotalSlots);
        slotDigests_.assign(kTotalSlots, 0);
    }
}

bool Node::listen(std::string& error) { return server_.listen(config_.host, config_.port, error); }

void Node::start() {
    server_.start([this](const std::string& method, const rpc::Strings& args) { return handle(method, args); });
    if (config_.mode == ClusterMode::Dynamic && !config_.lb.empty()) {
        threads_.emplace_back([this] { heartbeatLoop(); });
    }
    if (config_.rounds > 0 && config_.gossipMs > 0) {
        threads_.emplace_back([this] {
            loop(config_.gossipMs, config_.mode == ClusterMode::Dynamic ? &Node::gossipDynamic : &Node::gossipRound);
        });
    }
    if (config_.syncMs > 0) {
        threads_.emplace_back([this] {
            loop(config_.syncMs, config_.mode == ClusterMode::Dynamic ? &Node::syncDynamic : &Node::syncRound);
        });
    }
}

void Node::stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    wake_.notify_all();
    for (std::thread& t : threads_) t.join();
    threads_.clear();
    server_.stop();
}

// --- local state ------------------------------------------------------------------

uint64_t Node::nextTs() {
    clock_ = std::max<uint64_t>(static_cast<uint64_t>(wallMs()), clock_ + 1);
    return clock_;
}

bool Node::mergeBucket(int b, const std::string& key, const Entry& entry) {
    auto& bucket = data_[static_cast<size_t>(b)];
    const auto it = bucket.find(key);
    if (it != bucket.end()) {
        if (!entry.newerThan(it->second)) return false;
        digests_[static_cast<size_t>(b)] ^= it->second.fingerprint(key);
        live_ -= !it->second.deleted;
    }
    digests_[static_cast<size_t>(b)] ^= entry.fingerprint(key);
    live_ += !entry.deleted;
    bucket[key] = entry;
    clock_ = std::max(clock_, entry.ts);
    return true;
}

bool Node::mergeSlot(int slot, const std::string& key, const Entry& entry) {
    auto& bucket = slotData_[static_cast<size_t>(slot)];
    const auto it = bucket.find(key);
    if (it != bucket.end()) {
        if (!entry.newerThan(it->second)) return false;
        slotDigests_[static_cast<size_t>(slot)] ^= it->second.fingerprint(key);
        live_ -= !it->second.deleted;
    }
    slotDigests_[static_cast<size_t>(slot)] ^= entry.fingerprint(key);
    live_ += !entry.deleted;
    bucket[key] = entry;
    clock_ = std::max(clock_, entry.ts);
    return true;
}

bool Node::merge(const std::string& key, const Entry& entry) {
    if (config_.mode == ClusterMode::Dynamic) return mergeSlot(slotOf(key), key, entry);
    return mergeBucket(bucketOf(key), key, entry);
}

bool Node::apply(const std::string& key, const Entry& entry) {
    std::lock_guard<std::mutex> lock(mutex_);
    return merge(key, entry);
}

void Node::write(const std::string& key, const std::string& value, bool deleted) {
    std::lock_guard<std::mutex> lock(mutex_);
    Entry e;
    e.value = deleted ? "" : value;
    e.deleted = deleted;
    if (config_.mode == ClusterMode::Dynamic) e.writeEpoch = slotMap_.at(slotOf(key)).ownerEpoch;
    e.ts = nextTs();
    e.origin = config_.id;
    merge(key, e);
    if (config_.rounds > 0) rumors_[key] = config_.rounds;
}

bool Node::get(const std::string& key, std::string& value) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto& bucket = config_.mode == ClusterMode::Dynamic
                             ? slotData_[static_cast<size_t>(slotOf(key))]
                             : data_[static_cast<size_t>(bucketOf(key))];
    const auto it = bucket.find(key);
    if (it == bucket.end() || it->second.deleted) return false;
    value = it->second.value;
    return true;
}

std::string Node::digestHash() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::string all;
    if (config_.mode == ClusterMode::Dynamic) {
        std::array<uint64_t, kBuckets> bdig{};
        for (int s = 0; s < kTotalSlots; ++s) bdig[static_cast<size_t>(s % kBuckets)] ^= slotDigests_[static_cast<size_t>(s)];
        for (uint64_t d : bdig) all += hex64(d);
    } else {
        for (uint64_t d : digests_) all += hex64(d);
    }
    return hex64(fnv1a(all));
}

SlotMap Node::currentMap() {
    std::lock_guard<std::mutex> lock(mutex_);
    return slotMap_;
}

NodeState Node::state() {
    std::lock_guard<std::mutex> lock(mutex_);
    return state_;
}

bool Node::leaseValid() {
    std::lock_guard<std::mutex> lock(mutex_);
    return steadyMs() < leaseUntilSteadyMs_;
}

void Node::setCoordinatorIsolated(bool isolated) { coordIsolated_.store(isolated); }
void Node::setReplicationPaused(bool paused) { replicationPaused_.store(paused); }

std::string Node::nextReqId() {
    return config_.id + "-" + std::to_string(reqSeq_.fetch_add(1, std::memory_order_relaxed));
}

void Node::installSlotMapLocked(const SlotMap& next) {
    if (next.mapVersion < slotMap_.mapVersion) return;
    const bool versionChanged = next.mapVersion > slotMap_.mapVersion;
    slotMap_ = next;
    if (!versionChanged || config_.mode != ClusterMode::Dynamic) return;

    // Quarantine data for slots we no longer own (unless slot is UNAVAILABLE or currently migrating).
    for (int s = 0; s < kTotalSlots; ++s) {
        const SlotInfo& si = slotMap_.at(s);
        if (si.state == SlotState::Unavailable) {
            // An intermediate map may have removed this process as a replica
            // before its primary also failed. Only named survivors can recover.
            const auto q = quarantine_.find(s);
            if (si.holds(config_.id) && q != quarantine_.end()) {
                for (const auto& [key, e] : q->second) mergeSlot(s, key, e);
                quarantine_.erase(q);
            }
            continue;
        }
        if (si.holds(config_.id)) {
            // Never merge a previous assignment into a verified replacement.
            quarantine_.erase(s);
            continue;
        }
        auto& bucket = slotData_[static_cast<size_t>(s)];
        if (!bucket.empty() && pausedSlots_.find(s) == pausedSlots_.end()) {
            auto& q = quarantine_[s];
            for (const auto& [k, e] : bucket) {
                auto it = q.find(k);
                if (it == q.end() || e.newerThan(it->second)) q[k] = e;
                live_ -= !e.deleted;
            }
            bucket.clear();
            slotDigests_[static_cast<size_t>(s)] = 0;
        }
    }
}

bool Node::refreshMapFromCoordinator() {
    if (config_.lb.empty() || coordIsolated_.load()) return false;
    const rpc::Reply r = rpc::Client(config_.lb, 1000).call("get-map");
    if (!r.ok) return false;
    SlotMap m;
    if (!SlotMap::deserialize(r.values, 0, m)) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    installSlotMapLocked(m);
    return true;
}

// --- Dynamic Request Handling ---------------------------------------------------

rpc::Reply Node::applyLocalWrite(int slot, const std::string& key, const std::string& value, bool deleted,
                                 uint64_t expectedEpoch, const std::string& reqId, const std::string& via) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (slotMap_.mapVersion == 0) return rpc::Reply::failure("RETRY_LATER: no slot map");
    if (state_ != NodeState::Ready) return rpc::Reply::failure("RETRY_LATER: node not ready");
    if (steadyMs() >= leaseUntilSteadyMs_) return rpc::Reply::failure("LEASE_EXPIRED");
    const SlotInfo& si = slotMap_.at(slot);
    if (si.state == SlotState::Unavailable || si.primary.empty()) return rpc::Reply::failure("SLOT_UNAVAILABLE");
    if (si.primary != config_.id) return rpc::Reply::failure("STALE_MAP:" + std::to_string(slotMap_.mapVersion));
    if (expectedEpoch != 0 && si.ownerEpoch != expectedEpoch) {
        return rpc::Reply::failure("STALE_MAP:" + std::to_string(slotMap_.mapVersion));
    }
    if (si.state == SlotState::Paused || pausedSlots_.count(slot)) return rpc::Reply::failure("RETRY_LATER");

    Entry e;
    e.value = deleted ? "" : value;
    e.deleted = deleted;
    e.writeEpoch = si.ownerEpoch;
    e.ts = nextTs();
    e.origin = config_.id;
    mergeSlot(slot, key, e);
    if (config_.rounds > 0) rumors_[key] = config_.rounds;

    return rpc::Reply::success({config_.id, via, std::to_string(slot), "primary", std::to_string(si.ownerEpoch), reqId});
}

rpc::Reply Node::handleOwnerForwarded(const std::string& method, const rpc::Strings& args) {
    // owner-get:    key, reqId, slot, expectedEpoch, via, callerMapVer
    // owner-delete: key, reqId, slot, expectedEpoch, via, callerMapVer
    // owner-put:    key, val, reqId, slot, expectedEpoch, via, callerMapVer
    const bool isPut = (method == "owner-put");
    const size_t expectedSize = isPut ? 7 : 6;
    if (args.size() != expectedSize) return rpc::Reply::failure("bad " + method + " args");

    const std::string& key = args[0];
    const std::string& val = isPut ? args[1] : "";
    const size_t idx = isPut ? 2 : 1;
    const std::string& reqId = args[idx];
    long long slotArg = -1;
    uint64_t expectedEpoch = 0;
    uint64_t callerMapVer = 0;
    if (!parseInt(args[idx + 1], slotArg) || !parseU64(args[idx + 2], expectedEpoch) ||
        !parseU64(args[idx + 4], callerMapVer)) {
        return rpc::Reply::failure("bad " + method + " numbers");
    }
    const std::string& via = args[idx + 3];
    const int actualSlot = slotOf(key);
    if (actualSlot != slotArg) return rpc::Reply::failure("slot mismatch");

    {
        uint64_t localVer = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            localVer = slotMap_.mapVersion;
        }
        if (callerMapVer > localVer) refreshMapFromCoordinator();
    }

    if (method == "owner-get") {
        std::lock_guard<std::mutex> lock(mutex_);
        if (slotMap_.mapVersion == 0) return rpc::Reply::failure("RETRY_LATER");
        if (state_ != NodeState::Ready && state_ != NodeState::Leaving) return rpc::Reply::failure("RETRY_LATER");
        const SlotInfo& si = slotMap_.at(actualSlot);
        if (si.state == SlotState::Unavailable || si.primary.empty()) return rpc::Reply::failure("SLOT_UNAVAILABLE");
        if (si.primary != config_.id || (expectedEpoch != 0 && si.ownerEpoch != expectedEpoch)) {
            return rpc::Reply::failure("STALE_MAP:" + std::to_string(slotMap_.mapVersion));
        }
        const auto& bucket = slotData_[static_cast<size_t>(actualSlot)];
        const auto it = bucket.find(key);
        const bool found = (it != bucket.end() && !it->second.deleted);
        const std::string outVal = found ? it->second.value : "";
        return rpc::Reply::success(
            {found ? "1" : "0", outVal, config_.id, via, std::to_string(actualSlot), "primary",
             std::to_string(si.ownerEpoch), reqId});
    }

    return applyLocalWrite(actualSlot, key, val, method == "owner-delete", expectedEpoch, reqId, via);
}

rpc::Reply Node::handleDynamicClient(const std::string& method, const rpc::Strings& args) {
    const std::string& key = args[0];
    const int slot = slotOf(key);
    const std::string reqId = nextReqId();
    const bool isGet = (method == "get");
    const bool isPut = (method == "put");

    for (int attempt = 0; attempt < 2; ++attempt) {
        std::string primaryId, primaryAddr;
        bool isReplica = false;
        uint64_t epoch = 0;
        uint64_t mapVer = 0;
        SlotState sstate = SlotState::Active;
        NodeState myState = NodeState::Joining;
        std::string localVal;
        bool localFound = false;

        {
            std::lock_guard<std::mutex> lock(mutex_);
            myState = state_;
            mapVer = slotMap_.mapVersion;
            if (mapVer == 0) {
                primaryId.clear();
            } else {
                const SlotInfo& si = slotMap_.at(slot);
                primaryId = si.primary;
                isReplica = si.hasReplica(config_.id);
                epoch = si.ownerEpoch;
                sstate = si.state;
                primaryAddr = slotMap_.addressOf(primaryId);
                if (isGet && (primaryId == config_.id || (isReplica && myState == NodeState::Ready))) {
                    const auto& bucket = slotData_[static_cast<size_t>(slot)];
                    const auto it = bucket.find(key);
                    localFound = (it != bucket.end() && !it->second.deleted);
                    if (localFound) localVal = it->second.value;
                }
            }
        }

        if (mapVer == 0) {
            if (attempt == 0 && refreshMapFromCoordinator()) continue;
            return rpc::Reply::failure("RETRY_LATER: no slot map");
        }
        if (sstate == SlotState::Unavailable || primaryId.empty()) return rpc::Reply::failure("SLOT_UNAVAILABLE");

        if (isGet) {
            if (primaryId == config_.id || (isReplica && myState == NodeState::Ready)) {
                const char* role = (primaryId == config_.id) ? "primary" : "replica";
                return rpc::Reply::success({localFound ? "1" : "0", localVal, config_.id, config_.id,
                                            std::to_string(slot), role, std::to_string(epoch), reqId});
            }
            if (primaryAddr.empty()) return rpc::Reply::failure("SLOT_UNAVAILABLE");
            const rpc::Reply r = rpc::Client(primaryAddr, 1000).call(
                "owner-get", {key, reqId, std::to_string(slot), std::to_string(epoch), config_.id, std::to_string(mapVer)});
            if (r.ok) return r;
            if (attempt == 0 && (r.ioError || r.error.rfind("STALE_MAP", 0) == 0)) {
                refreshMapFromCoordinator();
                continue;
            }
            return r;
        }

        // PUT / DELETE
        if (primaryId == config_.id) {
            const rpc::Reply r = applyLocalWrite(slot, key, isPut ? args[1] : "", method == "delete", epoch, reqId, config_.id);
            if (!r.ok && attempt == 0 && r.error.rfind("STALE_MAP", 0) == 0) {
                refreshMapFromCoordinator();
                continue;
            }
            return r;
        }

        if (sstate == SlotState::Paused) return rpc::Reply::failure("RETRY_LATER");
        if (primaryAddr.empty()) return rpc::Reply::failure("SLOT_UNAVAILABLE");

        const rpc::Strings fwdArgs =
            isPut ? rpc::Strings{key, args[1], reqId, std::to_string(slot), std::to_string(epoch), config_.id,
                                 std::to_string(mapVer)}
                  : rpc::Strings{key, reqId, std::to_string(slot), std::to_string(epoch), config_.id,
                                 std::to_string(mapVer)};
        // Non-idempotent write forwarding: retry ONLY if connect() failed before sending anything.
        const rpc::Reply r = rpc::Client(primaryAddr, 1000).call(isPut ? "owner-put" : "owner-delete", fwdArgs, false);
        if (r.ok) return r;
        if (r.ioError) {
            if (attempt == 0 && r.error.rfind("cannot connect to ", 0) == 0) {
                refreshMapFromCoordinator();
                continue;
            }
            return rpc::Reply::failure("WRITE_OUTCOME_UNKNOWN");
        }
        if (attempt == 0 && r.error.rfind("STALE_MAP", 0) == 0) {
            refreshMapFromCoordinator();
            continue;
        }
        return r;
    }
    return rpc::Reply::failure("RETRY_LATER");
}

rpc::Reply Node::handleMigrationRpc(const std::string& method, const rpc::Strings& args) {
    if (method == "set-map") {
        // args: [optional stateTag ("STATE", stateStr)], followed by serialized SlotMap
        if (args.empty()) return rpc::Reply::failure("bad set-map");
        size_t offset = 0;
        bool hasState = false;
        NodeState newState = NodeState::Ready;
        if (args.size() >= 2 && args[0] == "STATE") {
            if (!parseNodeState(args[1], newState)) return rpc::Reply::failure("bad state");
            hasState = true;
            offset = 2;
        }
        uint64_t version = 0;
        if (!hasState && parseU64(args[offset], version)) {
            std::lock_guard<std::mutex> lock(mutex_);
            if (slotMap_.mapVersion >= version) return rpc::Reply::success({std::to_string(slotMap_.mapVersion)});
        }
        SlotMap m;
        if (!SlotMap::deserialize(args, offset, m)) return rpc::Reply::failure("bad slot map");
        std::lock_guard<std::mutex> lock(mutex_);
        installSlotMapLocked(m);
        if (hasState) state_ = newState;
        return rpc::Reply::success({std::to_string(slotMap_.mapVersion)});
    }

    if (method == "prepare") {
        // args: transferId, expectedMapVer, slotRangesText, newEpoch
        if (args.size() != 4) return rpc::Reply::failure("bad prepare args");
        const std::string& transferId = args[0];
        uint64_t expectedMapVer = 0;
        if (!parseU64(args[1], expectedMapVer)) return rpc::Reply::failure("bad prepare version");
        std::vector<int> slots;
        if (!decodeSlotRanges(args[2], slots)) return rpc::Reply::failure("bad prepare slots");

        {
            uint64_t localVer = 0;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                localVer = slotMap_.mapVersion;
            }
            if (expectedMapVer > localVer) refreshMapFromCoordinator();
        }

        std::lock_guard<std::mutex> lock(mutex_);
        if (slotMap_.mapVersion != expectedMapVer) return rpc::Reply::failure("STALE_MAP");
        for (int slot : slots) {
            if (slotMap_.at(slot).primary != config_.id) return rpc::Reply::failure("not primary");
        }
        // Idempotent if already prepared for same transferId.
        if (snapshots_.count(transferId)) {
            const auto& vec = snapshots_[transferId];
            uint64_t d = 0;
            for (const auto& [k, e] : vec) d ^= e.fingerprint(k);
            return rpc::Reply::success({std::to_string(vec.size()), hex64(d)});
        }
        std::vector<std::pair<std::string, Entry>> snap;
        uint64_t d = 0;
        for (int s : slots) {
            pausedSlots_[s] = transferId;
            for (const auto& [k, e] : slotData_[static_cast<size_t>(s)]) {
                snap.emplace_back(k, e);
                d ^= e.fingerprint(k);
            }
        }
        snapshotSlots_[transferId] = std::move(slots);
        snapshots_[transferId] = std::move(snap);
        return rpc::Reply::success({std::to_string(snapshots_[transferId].size()), hex64(d)});
    }

    if (method == "push-transfer") {
        // args: transferId, targetAddr, maxBatchBytes
        if (args.size() != 3) return rpc::Reply::failure("bad push-transfer args");
        const std::string& transferId = args[0];
        const std::string& targetAddr = args[1];
        long long maxBatchBytes = 256 * 1024;
        if (!parseInt(args[2], maxBatchBytes) || maxBatchBytes < 1024) maxBatchBytes = 256 * 1024;

        std::vector<std::pair<std::string, Entry>> snap;
        std::string slotsText;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto it = snapshots_.find(transferId);
            if (it == snapshots_.end()) return rpc::Reply::failure("unknown transferId");
            snap = it->second;
            slotsText = encodeSlotRanges(snapshotSlots_[transferId]);
        }

        rpc::Client client(targetAddr, 3000);
        size_t totalBytes = 0;
        uint64_t seq = 0;
        size_t idx = 0;
        do {
            rpc::Strings batch = {transferId, std::to_string(seq++), slotsText};
            size_t approxBytes = 0;
            while (idx < snap.size()) {
                const auto& [k, e] = snap[idx];
                const size_t sz = k.size() + e.value.size() + e.origin.size() + 32;
                if (batch.size() > 3 && approxBytes + sz > static_cast<size_t>(maxBatchBytes)) break;
                appendEntryV2(batch, k, e);
                approxBytes += sz;
                ++idx;
            }
            totalBytes += approxBytes;
            const rpc::Reply r = client.call("transfer-batch", batch);
            if (!r.ok) return rpc::Reply::failure("transfer-batch failed: " + r.error);
        } while (idx < snap.size());

        return rpc::Reply::success({std::to_string(snap.size()), std::to_string(totalBytes)});
    }

    if (method == "transfer-batch") {
        // args: transferId, batchSeq, slotRangesText, [entries...]
        if (args.size() < 3) return rpc::Reply::failure("bad transfer-batch args");
        const std::string& transferId = args[0];
        uint64_t seq = 0;
        if (!parseU64(args[1], seq)) return rpc::Reply::failure("bad batch seq");
        std::vector<int> slots;
        if (!decodeSlotRanges(args[2], slots)) return rpc::Reply::failure("bad batch slots");

        std::lock_guard<std::mutex> lock(mutex_);
        StagingTransfer& st = staging_[transferId];
        st.transferId = transferId;
        if (st.slots.empty()) st.slots = std::move(slots);
        if (st.appliedSeqs.count(seq)) {
            return rpc::Reply::success({std::to_string(st.entryCount), hex64(st.digest)});
        }
        std::string key;
        Entry e;
        for (size_t at = 3; readEntryV2(args, at, key, e); at += kEntryV2Fields) {
            const int s = slotOf(key);
            auto& bucket = st.data[s];
            const auto it = bucket.find(key);
            if (it != bucket.end()) {
                if (!e.newerThan(it->second)) continue;
                st.digest ^= it->second.fingerprint(key);
                st.entryCount--;
            }
            st.digest ^= e.fingerprint(key);
            st.entryCount++;
            bucket[key] = e;
        }
        st.appliedSeqs.insert(seq);
        return rpc::Reply::success({std::to_string(st.entryCount), hex64(st.digest)});
    }

    if (method == "verify") {
        // args: transferId, expectedCount, expectedDigestHex
        if (args.size() != 3) return rpc::Reply::failure("bad verify args");
        const std::string& transferId = args[0];
        uint64_t expectedCount = 0;
        if (!parseU64(args[1], expectedCount)) return rpc::Reply::failure("bad verify count");

        std::lock_guard<std::mutex> lock(mutex_);
        const auto it = staging_.find(transferId);
        if (it == staging_.end()) return rpc::Reply::failure("staging not found");
        if (it->second.entryCount != expectedCount || hex64(it->second.digest) != args[2]) {
            return rpc::Reply::failure("verify mismatch: got count=" + std::to_string(it->second.entryCount) +
                                       " digest=" + hex64(it->second.digest));
        }
        return rpc::Reply::success({std::to_string(it->second.entryCount), hex64(it->second.digest)});
    }

    if (method == "install-transfer") {
        uint64_t version = 0, count = 0;
        if (args.size() != 4 || !parseU64(args[1], version) || !parseU64(args[2], count))
            return rpc::Reply::failure("bad install args");
        std::lock_guard<std::mutex> lock(mutex_);
        const auto it = staging_.find(args[0]);
        if (it == staging_.end() || it->second.entryCount != count || hex64(it->second.digest) != args[3] ||
            slotMap_.mapVersion != version)
            return rpc::Reply::failure("missing snapshot or stale map");
        for (const auto& [slot, entries] : it->second.data)
            for (const auto& [key, entry] : entries) mergeSlot(slot, key, entry);
        it->second.installed = true;
        return rpc::Reply::success({args[0]});
    }

    if (method == "commit") {
        // args: transferId, serializedSlotMap...
        if (args.size() < 3) return rpc::Reply::failure("bad commit args");
        const std::string& transferId = args[0];
        SlotMap m;
        if (!SlotMap::deserialize(args, 1, m)) return rpc::Reply::failure("bad commit slot map");

        std::lock_guard<std::mutex> lock(mutex_);
        if (m.mapVersion < slotMap_.mapVersion) return rpc::Reply::failure("STALE_MAP");
        staging_.erase(transferId);
        const auto spIt = snapshotSlots_.find(transferId);
        if (spIt != snapshotSlots_.end()) {
            for (int s : spIt->second) {
                const auto pIt = pausedSlots_.find(s);
                if (pIt != pausedSlots_.end() && pIt->second == transferId) pausedSlots_.erase(pIt);
            }
            snapshotSlots_.erase(spIt);
        }
        snapshots_.erase(transferId);
        installSlotMapLocked(m);
        return rpc::Reply::success({std::to_string(slotMap_.mapVersion)});
    }

    if (method == "abort") {
        // args: transferId
        if (args.size() != 1) return rpc::Reply::failure("bad abort args");
        const std::string& transferId = args[0];
        std::lock_guard<std::mutex> lock(mutex_);
        const auto staged = staging_.find(transferId);
        if (staged != staging_.end() && staged->second.installed) {
            for (int slot : staged->second.slots) {
                const auto& si = slotMap_.at(slot);
                if (si.holds(config_.id) || si.state == SlotState::Unavailable) continue;
                auto& bucket = slotData_[static_cast<size_t>(slot)];
                for (const auto& [_, e] : bucket) live_ -= !e.deleted;
                bucket.clear();
                slotDigests_[static_cast<size_t>(slot)] = 0;
            }
        }
        staging_.erase(transferId);
        const auto spIt = snapshotSlots_.find(transferId);
        if (spIt != snapshotSlots_.end()) {
            for (int s : spIt->second) {
                const auto pIt = pausedSlots_.find(s);
                if (pIt != pausedSlots_.end() && pIt->second == transferId) pausedSlots_.erase(pIt);
            }
            snapshotSlots_.erase(spIt);
        }
        snapshots_.erase(transferId);
        return rpc::Reply::success();
    }

    if (method == "cleanup-slots") {
        // args: slotRangesText, mapVersion
        uint64_t version = 0;
        if (args.size() != 2 || !parseU64(args[1], version)) return rpc::Reply::failure("bad cleanup-slots args");
        std::vector<int> slots;
        if (!decodeSlotRanges(args[0], slots)) return rpc::Reply::failure("bad cleanup slots");
        std::lock_guard<std::mutex> lock(mutex_);
        if (slotMap_.mapVersion != version) return rpc::Reply::failure("STALE_MAP");
        size_t removed = 0;
        for (int s : slots) {
            const SlotInfo& si = slotMap_.at(s);
            if (si.holds(config_.id) || si.state != SlotState::Active) continue;
            quarantine_.erase(s);
            auto& bucket = slotData_[static_cast<size_t>(s)];
            for (const auto& [_, e] : bucket) live_ -= !e.deleted;
            removed += bucket.size();
            bucket.clear();
            slotDigests_[static_cast<size_t>(s)] = 0;
        }
        return rpc::Reply::success({std::to_string(removed)});
    }

    if (method == "pull-quarantine") {
        // args: slotRangesText
        if (args.size() != 1) return rpc::Reply::failure("bad pull-quarantine args");
        std::vector<int> slots;
        if (!decodeSlotRanges(args[0], slots)) return rpc::Reply::failure("bad slots");
        std::lock_guard<std::mutex> lock(mutex_);
        rpc::Strings out;
        for (int s : slots) {
            const auto qIt = quarantine_.find(s);
            if (qIt != quarantine_.end()) {
                for (const auto& [k, e] : qIt->second) appendEntryV2(out, k, e);
            }
            for (const auto& [k, e] : slotData_[static_cast<size_t>(s)]) appendEntryV2(out, k, e);
        }
        return rpc::Reply::success(out);
    }

    if (method == "clear-quarantine") {
        std::lock_guard<std::mutex> lock(mutex_);
        quarantine_.clear();
        return rpc::Reply::success();
    }

    if (method == "restore-entries") {
        // args: 6-field entries...
        std::lock_guard<std::mutex> lock(mutex_);
        std::string key;
        Entry e;
        size_t merged = 0;
        for (size_t at = 0; readEntryV2(args, at, key, e); at += kEntryV2Fields) {
            if (mergeSlot(slotOf(key), key, e)) ++merged;
        }
        return rpc::Reply::success({std::to_string(merged)});
    }

    return rpc::Reply::failure("unknown migration method: " + method);
}

// --- RPC methods ----------------------------------------------------------------

rpc::Reply Node::handle(const std::string& method, const rpc::Strings& args) {
    // Client API: full vs dynamic.
    if ((method == "get" && args.size() == 1) || (method == "put" && args.size() == 2) ||
        (method == "delete" && args.size() == 1)) {
        if (config_.mode == ClusterMode::Dynamic) return handleDynamicClient(method, args);
        if (method == "get") {
            std::string value;
            const bool found = get(args[0], value);
            return rpc::Reply::success({found ? "1" : "0", value, config_.id});
        }
        write(args[0], method == "put" ? args[1] : "", method == "delete");
        return rpc::Reply::success({config_.id});
    }

    if (method == "owner-get" || method == "owner-put" || method == "owner-delete") {
        return handleOwnerForwarded(method, args);
    }

    if (method == "ping") {
        std::lock_guard<std::mutex> lock(mutex_);
        return rpc::Reply::success({config_.id, std::to_string(incarnation_), std::to_string(kProtocolVersion),
                                    std::to_string(slotMap_.mapVersion), toString(state_)});
    }

    if (method == "locate" && args.size() == 1) {
        const int slot = slotOf(args[0]);
        std::lock_guard<std::mutex> lock(mutex_);
        if (config_.mode == ClusterMode::Full || slotMap_.mapVersion == 0) {
            return rpc::Reply::failure("no dynamic slot map");
        }
        return rpc::Reply::success(slotMap_.locate(slot));
    }

    if (method == "local-get" && args.size() == 1) {
        const std::string& key = args[0];
        const int slot = slotOf(key);
        std::lock_guard<std::mutex> lock(mutex_);
        std::string role = "full";
        uint64_t epoch = 0;
        if (config_.mode == ClusterMode::Dynamic) {
            if (slotMap_.mapVersion > 0) {
                const SlotInfo& si = slotMap_.at(slot);
                epoch = si.ownerEpoch;
                if (si.primary == config_.id) role = "primary";
                else if (si.hasReplica(config_.id)) role = "replica";
                else role = "none";
            } else {
                role = "none";
            }
        }
        const auto& bucket = config_.mode == ClusterMode::Dynamic
                                 ? slotData_[static_cast<size_t>(slot)]
                                 : data_[static_cast<size_t>(bucketOf(key))];
        const auto it = bucket.find(key);
        if (it == bucket.end()) {
            return rpc::Reply::success(
                {"0", "", "0", config_.id, std::to_string(slot), role, std::to_string(epoch), "0", "0", ""});
        }
        const Entry& e = it->second;
        return rpc::Reply::success({e.deleted ? "0" : "1", e.deleted ? "" : e.value, e.deleted ? "1" : "0", config_.id,
                                    std::to_string(slot), role, std::to_string(epoch), std::to_string(e.writeEpoch),
                                    std::to_string(e.ts), e.origin});
    }

    if (method == "gossip") {
        if (config_.mode == ClusterMode::Dynamic && !args.empty() && args[0] == "v2") {
            // ["v2", senderMapVer, (slot, ownerEpoch, key, val, del, writeEpoch, ts, origin)...]
            if (args.size() < 2) return rpc::Reply::failure("bad dynamic gossip");
            uint64_t senderMapVer = 0;
            if (!parseU64(args[1], senderMapVer)) return rpc::Reply::failure("bad gossip mapVer");
            uint64_t localVer = 0;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                localVer = slotMap_.mapVersion;
            }
            if (senderMapVer > localVer) refreshMapFromCoordinator();

            std::lock_guard<std::mutex> lock(mutex_);
            for (size_t at = 2; at + 8 <= args.size(); at += 8) {
                long long slot = -1;
                uint64_t msgEpoch = 0;
                uint64_t wEpoch = 0;
                uint64_t ts = 0;
                if (!parseInt(args[at], slot) || slot < 0 || slot >= kTotalSlots ||
                    !parseU64(args[at + 1], msgEpoch) || !parseU64(args[at + 5], wEpoch) ||
                    !parseU64(args[at + 6], ts)) {
                    continue;
                }
                const SlotInfo& si = slotMap_.at(static_cast<int>(slot));
                if (si.state == SlotState::Unavailable) continue;
                if (!si.holds(config_.id)) continue;
                if (msgEpoch != si.ownerEpoch || slotOf(args[at + 2]) != slot) continue; // reject stale epoch gossip
                Entry e{args[at + 3], args[at + 4] == "1", wEpoch, ts, args[at + 7]};
                mergeSlot(static_cast<int>(slot), args[at + 2], e);
            }
            return rpc::Reply::success();
        }
        std::lock_guard<std::mutex> lock(mutex_);
        std::string key;
        Entry e;
        for (size_t at = 0; readEntry(args, at, key, e); at += kEntryFields) {
            if (merge(key, e) && config_.rounds > 0) rumors_[key] = config_.rounds;
        }
        return rpc::Reply::success();
    }

    if (method == "digest") {
        std::lock_guard<std::mutex> lock(mutex_);
        rpc::Strings out;
        for (uint64_t d : digests_) out.push_back(hex64(d));
        return rpc::Reply::success(out);
    }

    if (method == "digest-v2" && args.size() == 2) {
        // args: callerMapVer, callerId
        uint64_t callerVer = 0;
        if (!parseU64(args[0], callerVer)) return rpc::Reply::failure("bad digest-v2 args");
        const std::string& callerId = args[1];
        uint64_t localVer = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            localVer = slotMap_.mapVersion;
        }
        if (callerVer > localVer) {
            refreshMapFromCoordinator();
        }
        std::lock_guard<std::mutex> lock(mutex_);
        if (slotMap_.mapVersion != callerVer) {
            return rpc::Reply::failure("STALE_MAP:" + std::to_string(slotMap_.mapVersion));
        }
        std::array<uint64_t, kBuckets> groupDigests{};
        for (int s : slotMap_.sharedSlots(config_.id, callerId)) {
            groupDigests[static_cast<size_t>(s % kBuckets)] ^= slotDigests_[static_cast<size_t>(s)];
        }
        rpc::Strings out = {std::to_string(slotMap_.mapVersion)};
        for (uint64_t d : groupDigests) out.push_back(hex64(d));
        return rpc::Reply::success(out);
    }

    if (method == "sync") {
        long long count = 0;
        if (args.empty() || !parseInt(args[0], count) || count < 0 || static_cast<size_t>(count) + 1 > args.size()) {
            return rpc::Reply::failure("bad sync request");
        }
        std::lock_guard<std::mutex> lock(mutex_);
        rpc::Strings mine;
        for (long long i = 1; i <= count; ++i) {
            long long b = -1;
            if (!parseInt(args[static_cast<size_t>(i)], b) || b < 0 || b >= kBuckets) {
                return rpc::Reply::failure("bad bucket");
            }
            for (const auto& [key, e] : data_[static_cast<size_t>(b)]) appendEntry(mine, key, e);
        }
        std::string key;
        Entry e;
        for (size_t at = static_cast<size_t>(count) + 1; readEntry(args, at, key, e); at += kEntryFields) merge(key, e);
        return rpc::Reply::success(mine);
    }

    if (method == "sync-v2") {
        // args: callerMapVer, callerId, groupCount, groupIds..., entries (8 fields each: slot, ownerEpoch, 6 entry fields)
        if (args.size() < 3) return rpc::Reply::failure("bad sync-v2");
        uint64_t callerVer = 0;
        long long gCount = 0;
        if (!parseU64(args[0], callerVer) || !parseInt(args[2], gCount) || gCount < 0 ||
            static_cast<size_t>(3 + gCount) > args.size()) {
            return rpc::Reply::failure("bad sync-v2 header");
        }
        const std::string& callerId = args[1];
        std::array<bool, kBuckets> wanted{};
        for (long long i = 0; i < gCount; ++i) {
            long long g = -1;
            if (!parseInt(args[static_cast<size_t>(3 + i)], g) || g < 0 || g >= kBuckets) {
                return rpc::Reply::failure("bad sync-v2 group");
            }
            wanted[static_cast<size_t>(g)] = true;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        if (slotMap_.mapVersion != callerVer) {
            return rpc::Reply::failure("STALE_MAP:" + std::to_string(slotMap_.mapVersion));
        }
        rpc::Strings mine;
        for (int s : slotMap_.sharedSlots(config_.id, callerId)) {
            if (!wanted[static_cast<size_t>(s % kBuckets)]) continue;
            const uint64_t ep = slotMap_.at(s).ownerEpoch;
            for (const auto& [k, e] : slotData_[static_cast<size_t>(s)]) {
                mine.push_back(std::to_string(s));
                mine.push_back(std::to_string(ep));
                appendEntryV2(mine, k, e);
            }
        }
        for (size_t at = static_cast<size_t>(3 + gCount); at + 8 <= args.size(); at += 8) {
            long long slot = -1;
            uint64_t msgEpoch = 0;
            uint64_t wEpoch = 0;
            uint64_t ts = 0;
            if (!parseInt(args[at], slot) || slot < 0 || slot >= kTotalSlots ||
                !parseU64(args[at + 1], msgEpoch) || !parseU64(args[at + 5], wEpoch) ||
                !parseU64(args[at + 6], ts)) {
                continue;
            }
            const SlotInfo& si = slotMap_.at(static_cast<int>(slot));
            if (si.state == SlotState::Unavailable) continue;
            if (!si.shares(config_.id, callerId)) {
                continue;
            }
            if (msgEpoch != si.ownerEpoch || slotOf(args[at + 2]) != slot) continue;
            Entry e{args[at + 3], args[at + 4] == "1", wEpoch, ts, args[at + 7]};
            mergeSlot(static_cast<int>(slot), args[at + 2], e);
        }
        return rpc::Reply::success(mine);
    }

    if (method == "slot-digests") {
        // Optional arg: slotRangesText. Returns [mapVersion, digestOfRequestedOrAllOwnedSlots, slotCount, entryCount]
        std::vector<int> requested;
        bool filter = false;
        if (!args.empty() && !args[0].empty()) {
            if (!decodeSlotRanges(args[0], requested)) return rpc::Reply::failure("bad slot ranges");
            filter = true;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        uint64_t d = 0;
        size_t count = 0;
        size_t liveCount = 0;
        auto accum = [&](int s) {
            d ^= slotDigests_[static_cast<size_t>(s)];
            for (const auto& [_, e] : slotData_[static_cast<size_t>(s)]) {
                ++count;
                if (!e.deleted) ++liveCount;
            }
        };
        if (filter) {
            for (int s : requested) accum(s);
        } else {
            for (int s = 0; s < kTotalSlots; ++s) accum(s);
        }
        return rpc::Reply::success({std::to_string(slotMap_.mapVersion), hex64(d), std::to_string(count),
                                    std::to_string(liveCount)});
    }

    if (method == "stats") {
        const std::string hash = digestHash();
        std::lock_guard<std::mutex> lock(mutex_);
        if (config_.mode == ClusterMode::Full) {
            size_t entries = 0;
            for (const auto& bucket : data_) entries += bucket.size();
            return rpc::Reply::success({config_.id, std::to_string(live_), std::to_string(entries), hash});
        }
        size_t entries = 0;
        size_t primaryKeys = 0;
        size_t replicaKeys = 0;
        size_t tombstones = 0;
        int primarySlots = 0;
        int replicaSlots = 0;
        for (int s = 0; s < kTotalSlots; ++s) {
            const SlotInfo& si = slotMap_.at(s);
            const bool isP = (slotMap_.mapVersion > 0 && si.primary == config_.id);
            const bool isR = (slotMap_.mapVersion > 0 && si.hasReplica(config_.id));
            if (isP) ++primarySlots;
            if (isR) ++replicaSlots;
            const auto& b = slotData_[static_cast<size_t>(s)];
            entries += b.size();
            for (const auto& [_, e] : b) {
                if (e.deleted) ++tombstones;
                else {
                    if (isP) ++primaryKeys;
                    else if (isR) ++replicaKeys;
                }
            }
        }
        const int64_t rem = std::max<int64_t>(0, leaseUntilSteadyMs_ - steadyMs());
        return rpc::Reply::success({config_.id, std::to_string(live_), std::to_string(entries), hash,
                                    std::to_string(primaryKeys), std::to_string(replicaKeys),
                                    std::to_string(tombstones), std::to_string(primarySlots),
                                    std::to_string(replicaSlots), std::to_string(slotMap_.mapVersion),
                                    toString(state_), std::to_string(rem)});
    }

    if (method == "set-map" || method == "prepare" || method == "push-transfer" || method == "transfer-batch" ||
        method == "verify" || method == "install-transfer" || method == "commit" || method == "abort" || method == "cleanup-slots" ||
        method == "pull-quarantine" || method == "clear-quarantine" || method == "restore-entries") {
        return handleMigrationRpc(method, args);
    }

    return rpc::Reply::failure("unknown method or wrong arguments: " + method);
}

// --- background loops -------------------------------------------------------------

void Node::loop(int intervalMs, void (Node::*round)(std::unordered_map<std::string, rpc::Client>&)) {
    std::unordered_map<std::string, rpc::Client> clients;
    std::unique_lock<std::mutex> lock(mutex_);
    while (!wake_.wait_for(lock, std::chrono::milliseconds(intervalMs), [this] { return stopping_; })) {
        lock.unlock();
        (this->*round)(clients);
        lock.lock();
    }
}

void Node::gossipRound(std::unordered_map<std::string, rpc::Client>& clients) {
    if (replicationPaused_.load()) return;
    rpc::Strings items;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = rumors_.begin(); it != rumors_.end();) {
            appendEntry(items, it->first, data_[static_cast<size_t>(bucketOf(it->first))][it->first]);
            it = --it->second <= 0 ? rumors_.erase(it) : std::next(it);
        }
    }
    if (items.empty() || config_.peers.empty()) return;
    const int64_t now = steadyMs();
    std::vector<std::string> targets;
    for (const std::string& peer : config_.peers) {
        if (skipUntil_[peer] <= now) targets.push_back(peer);
    }
    if (targets.empty()) targets = config_.peers;
    std::shuffle(targets.begin(), targets.end(), rng());
    targets.resize(std::min<size_t>(targets.size(), static_cast<size_t>(config_.fanout)));
    for (const std::string& peer : targets) {
        if (clientFor(clients, peer, 300).call("gossip", items).ioError) skipUntil_[peer] = steadyMs() + 2000;
    }
}

void Node::gossipDynamic(std::unordered_map<std::string, rpc::Client>& clients) {
    if (replicationPaused_.load()) return;
    std::map<std::string, rpc::Strings> perTarget;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (slotMap_.mapVersion == 0) return;
        for (auto it = rumors_.begin(); it != rumors_.end();) {
            const std::string& key = it->first;
            const int slot = slotOf(key);
            const SlotInfo& si = slotMap_.at(slot);
            if (si.primary == config_.id && si.state == SlotState::Active) {
                for (const auto& replica : si.replicas) {
                    const std::string addr = slotMap_.addressOf(replica);
                    const auto eIt = slotData_[static_cast<size_t>(slot)].find(key);
                    if (!addr.empty() && eIt != slotData_[static_cast<size_t>(slot)].end()) {
                        auto& vec = perTarget[addr];
                        if (vec.empty()) vec = {"v2", std::to_string(slotMap_.mapVersion)};
                        vec.push_back(std::to_string(slot));
                        vec.push_back(std::to_string(si.ownerEpoch));
                        appendEntryV2(vec, key, eIt->second);
                    }
                }
            }
            it = --it->second <= 0 ? rumors_.erase(it) : std::next(it);
        }
    }
    const int64_t now = steadyMs();
    for (const auto& [addr, items] : perTarget) {
        if (skipUntil_[addr] > now) continue;
        if (clientFor(clients, addr, 300).call("gossip", items).ioError) skipUntil_[addr] = steadyMs() + 1000;
    }
}

void Node::syncRound(std::unordered_map<std::string, rpc::Client>& clients) {
    if (replicationPaused_.load() || config_.peers.empty()) return;
    const std::string& peer = config_.peers[rng()() % config_.peers.size()];
    const rpc::Reply theirs = clientFor(clients, peer, 1000).call("digest");
    if (!theirs.ok || theirs.values.size() != kBuckets) return;
    rpc::Strings request = {""};
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (int b = 0; b < kBuckets; ++b) {
            if (hex64(digests_[static_cast<size_t>(b)]) != theirs.values[static_cast<size_t>(b)]) {
                request.push_back(std::to_string(b));
            }
        }
        request[0] = std::to_string(request.size() - 1);
        if (request.size() == 1) return;
        for (size_t i = 1, n = request.size(); i < n; ++i) {
            for (const auto& [key, e] : data_[std::stoul(request[i])]) appendEntry(request, key, e);
        }
    }
    const rpc::Reply back = clientFor(clients, peer, 10000).call("sync", request);
    if (!back.ok) return;
    std::lock_guard<std::mutex> lock(mutex_);
    std::string key;
    Entry e;
    for (size_t at = 0; readEntry(back.values, at, key, e); at += kEntryFields) merge(key, e);
}

void Node::syncDynamic(std::unordered_map<std::string, rpc::Client>& clients) {
    if (replicationPaused_.load()) return;
    std::string partnerId;
    std::string partnerAddr;
    uint64_t localVer = 0;
    std::array<uint64_t, kBuckets> myGroups{};
    std::vector<int> shared;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (slotMap_.mapVersion == 0) return;
        localVer = slotMap_.mapVersion;
        std::set<std::string> partners;
        for (int s = 0; s < kTotalSlots; ++s) {
            const SlotInfo& si = slotMap_.at(s);
            if (si.state == SlotState::Unavailable) continue;
            if (si.primary == config_.id) partners.insert(si.replicas.begin(), si.replicas.end());
            else if (si.hasReplica(config_.id) && !si.primary.empty()) partners.insert(si.primary);
        }
        if (partners.empty()) return;
        std::vector<std::string> pList(partners.begin(), partners.end());
        partnerId = pList[syncPartnerIdx_++ % pList.size()];
        partnerAddr = slotMap_.addressOf(partnerId);
        if (partnerAddr.empty()) return;
        shared = slotMap_.sharedSlots(config_.id, partnerId);
        for (int s : shared) myGroups[static_cast<size_t>(s % kBuckets)] ^= slotDigests_[static_cast<size_t>(s)];
    }

    const rpc::Reply theirs =
        clientFor(clients, partnerAddr, 1000).call("digest-v2", {std::to_string(localVer), config_.id});
    if (!theirs.ok) {
        if (theirs.error.rfind("STALE_MAP", 0) == 0) refreshMapFromCoordinator();
        return;
    }
    if (theirs.values.size() != kBuckets + 1) return;

    std::array<bool, kBuckets> diff{};
    std::vector<int> diffGroups;
    for (int g = 0; g < kBuckets; ++g) {
        if (hex64(myGroups[static_cast<size_t>(g)]) != theirs.values[static_cast<size_t>(1 + g)]) {
            diff[static_cast<size_t>(g)] = true;
            diffGroups.push_back(g);
        }
    }
    if (diffGroups.empty()) return;

    rpc::Strings request = {std::to_string(localVer), config_.id, std::to_string(diffGroups.size())};
    for (int g : diffGroups) request.push_back(std::to_string(g));
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (slotMap_.mapVersion != localVer) return;
        for (int s : shared) {
            if (!diff[static_cast<size_t>(s % kBuckets)]) continue;
            const uint64_t ep = slotMap_.at(s).ownerEpoch;
            for (const auto& [k, e] : slotData_[static_cast<size_t>(s)]) {
                request.push_back(std::to_string(s));
                request.push_back(std::to_string(ep));
                appendEntryV2(request, k, e);
            }
        }
    }

    const rpc::Reply back = clientFor(clients, partnerAddr, 10000).call("sync-v2", request);
    if (!back.ok) {
        if (back.error.rfind("STALE_MAP", 0) == 0) refreshMapFromCoordinator();
        return;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    if (slotMap_.mapVersion != localVer) return;
    for (size_t at = 0; at + 8 <= back.values.size(); at += 8) {
        long long slot = -1;
        uint64_t msgEpoch = 0;
        uint64_t wEpoch = 0;
        uint64_t ts = 0;
        if (!parseInt(back.values[at], slot) || slot < 0 || slot >= kTotalSlots ||
            !parseU64(back.values[at + 1], msgEpoch) || !parseU64(back.values[at + 5], wEpoch) ||
            !parseU64(back.values[at + 6], ts)) {
            continue;
        }
        const SlotInfo& si = slotMap_.at(static_cast<int>(slot));
        if (si.state == SlotState::Unavailable) continue;
        if (!si.shares(config_.id, partnerId)) {
            continue;
        }
        if (msgEpoch != si.ownerEpoch || slotOf(back.values[at + 2]) != slot) continue;
        Entry e{back.values[at + 3], back.values[at + 4] == "1", wEpoch, ts, back.values[at + 7]};
        mergeSlot(static_cast<int>(slot), back.values[at + 2], e);
    }
}

void Node::heartbeatLoop() {
    rpc::Client coord(config_.lb, 1000);
    bool joined = false;

    auto waitStep = [this](int ms) {
        std::unique_lock<std::mutex> lock(mutex_);
        return wake_.wait_for(lock, std::chrono::milliseconds(ms), [this] { return stopping_; });
    };

    auto syncBeforeReady = [this]() {
        std::unordered_map<std::string, rpc::Client> tmpClients;
        size_t partnerCount = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (slotMap_.mapVersion == 0) return;
            std::set<std::string> partners;
            for (int s = 0; s < kTotalSlots; ++s) {
                const SlotInfo& si = slotMap_.at(s);
                if (si.state == SlotState::Unavailable) continue;
                if (si.primary == config_.id) partners.insert(si.replicas.begin(), si.replicas.end());
                else if (si.hasReplica(config_.id) && !si.primary.empty()) partners.insert(si.primary);
            }
            partnerCount = partners.size();
        }
        for (size_t i = 0; i < partnerCount; ++i) syncDynamic(tmpClients);
    };

    while (true) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stopping_) break;
        }
        if (coordIsolated_.load()) {
            if (waitStep(50)) break;
            continue;
        }
        if (!joined) {
            const std::string selfAddr = address();
            const rpc::Reply r = coord.call(
                "join", {config_.id, selfAddr, std::to_string(incarnation_), std::to_string(kProtocolVersion)});
            if (r.ok && r.values.size() >= 4) {
                uint64_t ttl = 2500;
                NodeState st = NodeState::Recovering;
                SlotMap m;
                if (parseU64(r.values[1], ttl) && parseNodeState(r.values[2], st) &&
                    SlotMap::deserialize(r.values, 3, m)) {
                    {
                        std::lock_guard<std::mutex> lock(mutex_);
                        leaseTtlMs_ = static_cast<int64_t>(ttl);
                        installSlotMapLocked(m);
                        state_ = st;
                    }
                    joined = true;
                    if (m.mapVersion > 0 && (st == NodeState::Recovering || st == NodeState::Joining)) {
                        syncBeforeReady();
                        const int64_t t0 = steadyMs();
                        const rpc::Reply rr = coord.call(
                            "ready", {config_.id, std::to_string(incarnation_), std::to_string(m.mapVersion)});
                        if (rr.ok && rr.values.size() >= 2) {
                            NodeState rst = NodeState::Ready;
                            uint64_t rttl = ttl;
                            if (parseNodeState(rr.values[0], rst) && parseU64(rr.values[1], rttl)) {
                                std::lock_guard<std::mutex> lock(mutex_);
                                state_ = rst;
                                if (rst == NodeState::Ready) leaseUntilSteadyMs_ = t0 + static_cast<int64_t>(rttl);
                            }
                        }
                    }
                    continue;
                }
            } else if (!r.ok && !r.ioError && r.error.rfind("DUPLICATE_NODE_ID", 0) == 0) {
                std::fprintf(stderr, "kvnode %s: %s\n", config_.id.c_str(), r.error.c_str());
                return;
            }
            if (waitStep(50)) break;
            continue;
        }

        uint64_t localVer = 0;
        NodeState curState = NodeState::Joining;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            localVer = slotMap_.mapVersion;
            curState = state_;
        }

        const int64_t t0 = steadyMs();
        const rpc::Reply r = coord.call(
            "heartbeat", {config_.id, std::to_string(incarnation_), std::to_string(localVer)});
        if (r.ok && r.values.size() >= 3) {
            uint64_t coordVer = 0;
            uint64_t ttl = 0;
            NodeState st = curState;
            if (parseU64(r.values[0], coordVer) && parseU64(r.values[1], ttl) && parseNodeState(r.values[2], st)) {
                if (coordVer > localVer) refreshMapFromCoordinator();
                bool needReady = false;
                {
                    std::lock_guard<std::mutex> lock(mutex_);
                    leaseTtlMs_ = static_cast<int64_t>(ttl);
                    state_ = st;
                    if (st == NodeState::Ready) leaseUntilSteadyMs_ = t0 + static_cast<int64_t>(ttl);
                    needReady = (st == NodeState::Recovering || st == NodeState::Joining) && slotMap_.mapVersion > 0;
                }
                if (needReady) {
                    syncBeforeReady();
                    const uint64_t ver = currentMap().mapVersion;
                    const int64_t rt0 = steadyMs();
                    const rpc::Reply rr =
                        coord.call("ready", {config_.id, std::to_string(incarnation_), std::to_string(ver)});
                    if (rr.ok && rr.values.size() >= 2) {
                        NodeState rst = NodeState::Ready;
                        uint64_t rttl = ttl;
                        if (parseNodeState(rr.values[0], rst) && parseU64(rr.values[1], rttl)) {
                            std::lock_guard<std::mutex> lock(mutex_);
                            state_ = rst;
                            if (rst == NodeState::Ready) leaseUntilSteadyMs_ = rt0 + static_cast<int64_t>(rttl);
                        }
                    }
                }
            }
        } else if (!r.ok && !r.ioError && r.error.rfind("UNKNOWN_INCARNATION", 0) == 0) {
            joined = false;
        } else if (!r.ok && !r.ioError && r.error == "NODE_RETIRED") {
            std::lock_guard<std::mutex> lock(mutex_);
            state_ = NodeState::Down;
            leaseUntilSteadyMs_ = 0;
            break;
        }

        if (waitStep(config_.heartbeatMs)) break;
    }
}

} // namespace kv
