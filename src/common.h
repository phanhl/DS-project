#pragma once
// Pieces shared by the node, the load balancer and the tools.
//
// Slot owners and replicas compare versions by epoch, timestamp and node ID.
// FNV-1a fingerprints entries for anti-entropy digests.

#include <cstdint>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

namespace kv {

constexpr int kBuckets = 64; // the key space is cut into this many buckets for anti-entropy
constexpr int kProtocolVersion = 3;

enum class NodeState { Joining, Recovering, Ready, Suspect, Down, Leaving };

const char* toString(NodeState s);
bool parseNodeState(std::string_view s, NodeState& out);

int64_t wallMs();   // wall clock, for version timestamps
int64_t steadyMs(); // monotonic clock, for measuring durations
void sleepMs(int64_t ms);

uint64_t fnv1a(std::string_view data);
std::string hex64(uint64_t v);

struct Entry {
    std::string value;
    bool deleted = false;    // a tombstone, kept so that the delete wins
    uint64_t writeEpoch = 0; // ownerEpoch at write time
    uint64_t ts = 0;         // hybrid timestamp in ms, see Node::nextTs
    std::string origin;      // id of the node that accepted the write

    bool newerThan(const Entry& o) const {
        return std::tie(writeEpoch, ts, origin) > std::tie(o.writeEpoch, o.ts, o.origin);
    }
    uint64_t fingerprint(const std::string& key) const;
};

// On the wire an entry is 6 strings: key, value, deleted (0/1), writeEpoch, ts, origin.
constexpr size_t kEntryV2Fields = 6;
void appendEntryV2(std::vector<std::string>& out, const std::string& key, const Entry& e);
bool readEntryV2(const std::vector<std::string>& in, size_t at, std::string& key, Entry& e);

bool parseInt(std::string_view s, long long& v);
bool parseU64(std::string_view s, uint64_t& v);
std::vector<std::string> split(std::string_view s, char sep); // empty parts are dropped

} // namespace kv
