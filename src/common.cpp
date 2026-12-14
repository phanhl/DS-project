#include "common.h"

#include <signal.h>

#include <chrono>
#include <thread>

#include "options.h"

namespace kv {

const char* toString(ClusterMode m) { return m == ClusterMode::Dynamic ? "dynamic" : "full"; }

bool parseMode(std::string_view s, ClusterMode& out) {
    if (s == "full") {
        out = ClusterMode::Full;
        return true;
    }
    if (s == "dynamic") {
        out = ClusterMode::Dynamic;
        return true;
    }
    return false;
}

const char* toString(NodeState s) {
    switch (s) {
    case NodeState::Joining: return "JOINING";
    case NodeState::Recovering: return "RECOVERING";
    case NodeState::Ready: return "READY";
    case NodeState::Suspect: return "SUSPECT";
    case NodeState::Down: return "DOWN";
    case NodeState::Leaving: return "LEAVING";
    }
    return "DOWN";
}

bool parseNodeState(std::string_view s, NodeState& out) {
    if (s == "JOINING") out = NodeState::Joining;
    else if (s == "RECOVERING") out = NodeState::Recovering;
    else if (s == "READY") out = NodeState::Ready;
    else if (s == "SUSPECT") out = NodeState::Suspect;
    else if (s == "DOWN") out = NodeState::Down;
    else if (s == "LEAVING") out = NodeState::Leaving;
    else return false;
    return true;
}

int64_t wallMs() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

int64_t steadyMs() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

void sleepMs(int64_t ms) { std::this_thread::sleep_for(std::chrono::milliseconds(ms)); }

uint64_t fnv1a(std::string_view data) {
    uint64_t h = 0xcbf29ce484222325ULL;
    for (unsigned char c : data) h = (h ^ c) * 0x100000001b3ULL;
    return h;
}

std::string hex64(uint64_t v) {
    static const char* digits = "0123456789abcdef";
    std::string out(16, '0');
    for (int i = 15; i >= 0; --i, v >>= 4) out[static_cast<size_t>(i)] = digits[v & 15];
    return out;
}

uint64_t Entry::fingerprint(const std::string& key) const {
    std::string text = key + '\0' + std::to_string(writeEpoch) + '\0' + std::to_string(ts) + '\0' + origin + '\0';
    text += deleted ? std::string("\x01") : '\0' + value;
    return fnv1a(text);
}

void appendEntry(std::vector<std::string>& out, const std::string& key, const Entry& e) {
    out.insert(out.end(), {key, e.value, e.deleted ? "1" : "0", std::to_string(e.ts), e.origin});
}

bool readEntry(const std::vector<std::string>& in, size_t at, std::string& key, Entry& e) {
    long long ts = 0;
    if (at + kEntryFields > in.size() || !parseInt(in[at + 3], ts) || ts < 0) return false;
    key = in[at];
    e.value = in[at + 1];
    e.deleted = in[at + 2] == "1";
    e.writeEpoch = 0;
    e.ts = static_cast<uint64_t>(ts);
    e.origin = in[at + 4];
    return true;
}

void appendEntryV2(std::vector<std::string>& out, const std::string& key, const Entry& e) {
    out.insert(out.end(),
               {key, e.value, e.deleted ? "1" : "0", std::to_string(e.writeEpoch), std::to_string(e.ts), e.origin});
}

bool readEntryV2(const std::vector<std::string>& in, size_t at, std::string& key, Entry& e) {
    uint64_t writeEpoch = 0;
    uint64_t ts = 0;
    if (at + kEntryV2Fields > in.size() || !parseU64(in[at + 3], writeEpoch) || !parseU64(in[at + 4], ts)) return false;
    key = in[at];
    e.value = in[at + 1];
    e.deleted = in[at + 2] == "1";
    e.writeEpoch = writeEpoch;
    e.ts = ts;
    e.origin = in[at + 5];
    return true;
}

bool parseInt(std::string_view s, long long& v) {
    if (s.empty() || s.size() > 19) return false;
    long long r = 0;
    size_t i = s[0] == '-' ? 1 : 0;
    if (i == s.size()) return false;
    for (; i < s.size(); ++i) {
        if (s[i] < '0' || s[i] > '9') return false;
        r = r * 10 + (s[i] - '0');
    }
    v = s[0] == '-' ? -r : r;
    return true;
}

bool parseU64(std::string_view s, uint64_t& v) {
    if (s.empty() || s.size() > 20) return false;
    uint64_t r = 0;
    for (char c : s) {
        if (c < '0' || c > '9') return false;
        const uint64_t d = static_cast<uint64_t>(c - '0');
        if (r > (UINT64_MAX - d) / 10) return false;
        r = r * 10 + d;
    }
    v = r;
    return true;
}

std::vector<std::string> split(std::string_view s, char sep) {
    std::vector<std::string> parts;
    size_t start = 0;
    while (start <= s.size()) {
        const size_t end = std::min(s.find(sep, start), s.size());
        if (end > start) parts.emplace_back(s.substr(start, end - start));
        start = end + 1;
    }
    return parts;
}

namespace {
sigset_t stopSignals() {
    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGINT);
    sigaddset(&set, SIGTERM);
    return set;
}
} // namespace

void blockStopSignals() {
    const sigset_t set = stopSignals();
    pthread_sigmask(SIG_BLOCK, &set, nullptr);
}

void waitForStopSignal() {
    const sigset_t set = stopSignals();
    int signal = 0;
    sigwait(&set, &signal);
}

} // namespace kv
