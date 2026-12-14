#include "slot_map.h"

#include <algorithm>

#include "common.h"

namespace kv {

uint16_t crc16Xmodem(std::string_view data) {
    uint16_t crc = 0;
    for (unsigned char b : data) {
        crc ^= static_cast<uint16_t>(b) << 8;
        for (int i = 0; i < 8; ++i) {
            if (crc & 0x8000u) crc = static_cast<uint16_t>((crc << 1) ^ 0x1021u);
            else crc = static_cast<uint16_t>(crc << 1);
        }
    }
    return crc;
}

const char* toString(SlotState s) {
    switch (s) {
    case SlotState::Active: return "ACTIVE";
    case SlotState::Paused: return "PAUSED";
    case SlotState::Unavailable: return "UNAVAILABLE";
    }
    return "UNAVAILABLE";
}

bool parseSlotState(std::string_view s, SlotState& out) {
    if (s == "ACTIVE") out = SlotState::Active;
    else if (s == "PAUSED") out = SlotState::Paused;
    else if (s == "UNAVAILABLE") out = SlotState::Unavailable;
    else return false;
    return true;
}

std::vector<SlotRange> compressSlotRanges(const std::vector<int>& sortedSlots) {
    std::vector<SlotRange> out;
    if (sortedSlots.empty()) return out;
    std::vector<int> sorted = sortedSlots;
    std::sort(sorted.begin(), sorted.end());
    sorted.erase(std::unique(sorted.begin(), sorted.end()), sorted.end());
    int start = sorted[0];
    int count = 1;
    for (size_t i = 1; i < sorted.size(); ++i) {
        if (sorted[i] == start + count) {
            ++count;
        } else {
            out.push_back({start, count});
            start = sorted[i];
            count = 1;
        }
    }
    out.push_back({start, count});
    return out;
}

bool expandSlotRanges(const std::vector<SlotRange>& ranges, std::vector<int>& out) {
    out.clear();
    for (const auto& r : ranges) {
        if (r.start < 0 || r.count <= 0 || r.start + r.count > kTotalSlots) return false;
        for (int i = 0; i < r.count; ++i) out.push_back(r.start + i);
    }
    return true;
}

std::string encodeSlotRanges(const std::vector<int>& slots) {
    std::string out;
    for (const auto& r : compressSlotRanges(slots)) {
        if (!out.empty()) out += ',';
        out += std::to_string(r.start);
        if (r.count > 1) out += '-' + std::to_string(r.start + r.count - 1);
    }
    return out;
}

bool decodeSlotRanges(std::string_view text, std::vector<int>& out) {
    out.clear();
    if (text.empty()) return true;
    for (const std::string& part : split(text, ',')) {
        const size_t dash = part.find('-');
        long long a = 0, b = 0;
        if (dash == std::string::npos) {
            if (!parseInt(part, a) || a < 0 || a >= kTotalSlots) return false;
            out.push_back(static_cast<int>(a));
        } else {
            if (!parseInt(std::string_view(part).substr(0, dash), a) ||
                !parseInt(std::string_view(part).substr(dash + 1), b) || a < 0 || b < a || b >= kTotalSlots) {
                return false;
            }
            for (long long s = a; s <= b; ++s) out.push_back(static_cast<int>(s));
        }
    }
    return true;
}

SlotMap SlotMap::createInitial(const std::vector<std::pair<std::string, std::string>>& nodes, int replicas) {
    SlotMap m;
    if (nodes.empty()) return m;
    m.mapVersion = 1;
    for (const auto& [id, addr] : nodes) m.nodeAddrs[id] = addr;
    const size_t n = nodes.size();
    const int base = kTotalSlots / static_cast<int>(n);
    const int rem = kTotalSlots % static_cast<int>(n);
    int cursor = 0;
    for (size_t i = 0; i < n; ++i) {
        const int count = base + (static_cast<int>(i) < rem ? 1 : 0);
        const std::string& primary = nodes[i].first;
        std::vector<std::string> copies;
        for (size_t j = 1; j < n && static_cast<int>(j) <= replicas; ++j)
            copies.push_back(nodes[(i + j) % n].first);
        for (int j = 0; j < count; ++j) {
            m.slots[static_cast<size_t>(cursor++)] = {primary, copies, 1, SlotState::Active};
        }
    }
    return m;
}

std::string SlotMap::addressOf(const std::string& nodeId) const {
    const auto it = nodeAddrs.find(nodeId);
    return it == nodeAddrs.end() ? std::string{} : it->second;
}

std::string encodeReplicas(const std::vector<std::string>& ids) {
    std::string result;
    for (const auto& id : ids) {
        if (!result.empty()) result += ',';
        result += id;
    }
    return result;
}

std::vector<std::string> SlotMap::locate(int slot) const {
    const auto& si = at(slot);
    const std::string first = si.replicas.empty() ? "" : si.replicas.front();
    // Keep the original eight fields and append extra (id, address) pairs.
    std::vector<std::string> out{std::to_string(slot), si.primary, addressOf(si.primary), first, addressOf(first),
                                 std::to_string(si.ownerEpoch), std::to_string(mapVersion), toString(si.state)};
    for (size_t i = 1; i < si.replicas.size(); ++i)
        out.insert(out.end(), {si.replicas[i], addressOf(si.replicas[i])});
    return out;
}

bool SlotMap::validate(std::string& error, int replicas, bool requireReplica) const {
    if (mapVersion == 0) {
        error = "mapVersion is 0";
        return false;
    }
    for (int s = 0; s < kTotalSlots; ++s) {
        const SlotInfo& info = slots[static_cast<size_t>(s)];
        if (info.state == SlotState::Unavailable) continue;
        if (info.primary.empty()) {
            error = "slot " + std::to_string(s) + " has empty primary";
            return false;
        }
        if (nodeAddrs.find(info.primary) == nodeAddrs.end()) {
            error = "slot " + std::to_string(s) + " primary " + info.primary + " missing address";
            return false;
        }
        for (auto it = info.replicas.begin(); it != info.replicas.end(); ++it) {
            if (*it == info.primary || !nodeAddrs.count(*it) || std::find(info.replicas.begin(), it, *it) != it) {
                error = "invalid replica for slot " + std::to_string(s);
                return false;
            }
        }
        const int count = static_cast<int>(info.replicas.size());
        if (count > replicas || (requireReplica && count != replicas)) {
            error = "wrong replica count for slot " + std::to_string(s);
            return false;
        }
        if (info.ownerEpoch == 0) {
            error = "slot " + std::to_string(s) + " has ownerEpoch 0";
            return false;
        }
    }
    return true;
}

std::map<std::string, int> SlotMap::primaryCounts() const {
    std::map<std::string, int> counts;
    for (const auto& [id, _] : nodeAddrs) counts[id] = 0;
    for (const auto& info : slots) {
        if (!info.primary.empty()) counts[info.primary]++;
    }
    return counts;
}

std::map<std::string, int> SlotMap::replicaCounts() const {
    std::map<std::string, int> counts;
    for (const auto& [id, _] : nodeAddrs) counts[id] = 0;
    for (const auto& info : slots) {
        for (const auto& id : info.replicas) counts[id]++;
    }
    return counts;
}

std::vector<int> SlotMap::sharedSlots(const std::string& a, const std::string& b) const {
    std::vector<int> out;
    if (a.empty() || b.empty() || a == b) return out;
    for (int s = 0; s < kTotalSlots; ++s) {
        const SlotInfo& info = slots[static_cast<size_t>(s)];
        if (info.shares(a, b)) {
            out.push_back(s);
        }
    }
    return out;
}

std::vector<int> SlotMap::diffSlots(const SlotMap& other) const {
    std::vector<int> out;
    for (int s = 0; s < kTotalSlots; ++s) {
        if (slots[static_cast<size_t>(s)] != other.slots[static_cast<size_t>(s)]) out.push_back(s);
    }
    return out;
}

std::vector<std::string> SlotMap::serialize() const {
    std::vector<std::string> out;
    out.push_back(std::to_string(mapVersion));
    out.push_back(std::to_string(nodeAddrs.size()));
    for (const auto& [id, addr] : nodeAddrs) {
        out.push_back(id);
        out.push_back(addr);
    }
    struct Run {
        int count;
        SlotInfo info;
    };
    std::vector<Run> runs;
    for (int s = 0; s < kTotalSlots; ++s) {
        const SlotInfo& cur = slots[static_cast<size_t>(s)];
        if (!runs.empty() && runs.back().info == cur) {
            runs.back().count++;
        } else {
            runs.push_back({1, cur});
        }
    }
    out.push_back(std::to_string(runs.size()));
    out.reserve(out.size() + runs.size() * 5);
    for (const auto& r : runs) {
        out.push_back(std::to_string(r.count));
        out.push_back(r.info.primary);
        out.push_back(encodeReplicas(r.info.replicas));
        out.push_back(std::to_string(r.info.ownerEpoch));
        out.push_back(toString(r.info.state));
    }
    return out;
}

bool SlotMap::deserialize(const std::vector<std::string>& in, size_t offset, SlotMap& out) {
    if (offset + 2 > in.size()) return false;
    uint64_t ver = 0;
    long long addrCount = 0;
    if (!parseU64(in[offset], ver) || !parseInt(in[offset + 1], addrCount) || addrCount < 0) return false;
    size_t pos = offset + 2;
    if (pos + static_cast<size_t>(addrCount) * 2 + 1 > in.size()) return false;
    SlotMap m;
    m.mapVersion = ver;
    for (long long i = 0; i < addrCount; ++i) {
        m.nodeAddrs[in[pos]] = in[pos + 1];
        pos += 2;
    }
    long long runCount = 0;
    if (!parseInt(in[pos++], runCount) || runCount < 0) return false;
    if (pos + static_cast<size_t>(runCount) * 5 != in.size()) return false;
    int slotIdx = 0;
    for (long long i = 0; i < runCount; ++i) {
        long long count = 0;
        uint64_t epoch = 0;
        SlotState st = SlotState::Active;
        if (!parseInt(in[pos], count) || count <= 0 || slotIdx + count > kTotalSlots ||
            !parseU64(in[pos + 3], epoch) || !parseSlotState(in[pos + 4], st)) {
            return false;
        }
        SlotInfo info{in[pos + 1], split(in[pos + 2], ','), epoch, st};
        for (long long j = 0; j < count; ++j) m.slots[static_cast<size_t>(slotIdx++)] = info;
        pos += 5;
    }
    if (slotIdx != kTotalSlots) return false;
    out = std::move(m);
    return true;
}

} // namespace kv
