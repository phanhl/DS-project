#pragma once
// Hash slots (16,384) and the cluster slot ownership map.

#include <algorithm>
#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kv {

constexpr int kTotalSlots = 16384;

// CRC16-XMODEM (poly 0x1021, init 0). "123456789" -> 0x31C3.
uint16_t crc16Xmodem(std::string_view data);
inline int slotOf(std::string_view key) { return static_cast<int>(crc16Xmodem(key) % kTotalSlots); }

enum class SlotState { Active, Paused, Unavailable };

const char* toString(SlotState s);
bool parseSlotState(std::string_view s, SlotState& out);

struct SlotInfo {
    std::string primary;
    std::vector<std::string> replicas;
    uint64_t ownerEpoch = 0;
    SlotState state = SlotState::Active;

    bool hasReplica(const std::string& id) const {
        return std::find(replicas.begin(), replicas.end(), id) != replicas.end();
    }
    bool holds(const std::string& id) const { return primary == id || hasReplica(id); }
    bool shares(const std::string& a, const std::string& b) const {
        return (primary == a && hasReplica(b)) || (primary == b && hasReplica(a));
    }
    bool operator==(const SlotInfo& o) const {
        return primary == o.primary && replicas == o.replicas && ownerEpoch == o.ownerEpoch && state == o.state;
    }
    bool operator!=(const SlotInfo& o) const { return !(*this == o); }
};

struct SlotRange {
    int start = 0;
    int count = 0;
};

std::vector<SlotRange> compressSlotRanges(const std::vector<int>& sortedSlots);
bool expandSlotRanges(const std::vector<SlotRange>& ranges, std::vector<int>& out);
std::string encodeSlotRanges(const std::vector<int>& slots);
bool decodeSlotRanges(std::string_view text, std::vector<int>& out);

std::string encodeReplicas(const std::vector<std::string>& ids);

struct SlotMap {
    uint64_t mapVersion = 0;
    std::vector<SlotInfo> slots = std::vector<SlotInfo>(kTotalSlots);
    std::map<std::string, std::string> nodeAddrs; // nodeId -> host:port

    // Builds an initial balanced map across `nodes` (nodeId, host:port).
    static SlotMap createInitial(const std::vector<std::pair<std::string, std::string>>& nodes, int replicas = 1);

    const SlotInfo& at(int slot) const { return slots[static_cast<size_t>(slot)]; }
    SlotInfo& at(int slot) { return slots[static_cast<size_t>(slot)]; }
    std::string addressOf(const std::string& nodeId) const;

    std::vector<std::string> locate(int slot) const;
    bool validate(std::string& error, int replicas = 1, bool requireReplica = true) const;
    std::map<std::string, int> primaryCounts() const;
    std::map<std::string, int> replicaCounts() const;
    std::vector<int> sharedSlots(const std::string& a, const std::string& b) const;
    std::vector<int> diffSlots(const SlotMap& other) const;

    // Compact RLE serialization for RPC and persistent metadata.
    std::vector<std::string> serialize() const;
    static bool deserialize(const std::vector<std::string>& in, size_t offset, SlotMap& out);
};

} // namespace kv
