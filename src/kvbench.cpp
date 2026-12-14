// kvbench: measurements for the experiments (run_experiments.sh calls these).
//
//   kvbench fill        --lb A --keys N [--clients C]
//   kvbench load        --lb A --clients C --seconds S [--reads 0.5] [--keys N]
//   kvbench stale       --lb A --delays 0,10,50,... [--samples N]
//   kvbench propagation --nodes A,B,... [--keys N] [--lb A]
//   kvbench recovery    --nodes A,B,... --node X [--lb A]
//   kvbench conflict    --nodes A,B,... [--keys N] [--lb A]
//
// In dynamic mode (auto-detected from --lb or --mode dynamic), convergence checks
// compare primary vs replica slot-digests on shared slots rather than requiring
// identical full-cluster digests across every node.
#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <map>
#include <random>
#include <set>
#include <thread>

#include "options.h"
#include "rpc.h"
#include "slot_map.h"

using namespace kv;

namespace {

struct Args {
    std::string lb, label, out, node, delays, mode;
    std::vector<std::string> nodes;
    long long keys, clients, samples;
    size_t replicas = 0;
    double seconds, reads;
};

void writeRows(const Args& a, const std::string& header, const std::vector<std::string>& rows) {
    if (a.out.empty()) return;
    const bool fresh = !std::ifstream(a.out).good();
    std::ofstream f(a.out, std::ios::app);
    if (fresh) f << header << "\n";
    for (const std::string& r : rows) f << a.label << "," << r << "\n";
}

void runThreads(long long n, const std::function<void(long long)>& work) {
    std::vector<std::thread> threads;
    for (long long i = 0; i < n; ++i) threads.emplace_back(work, i);
    for (std::thread& t : threads) t.join();
}

double nowMs() {
    using namespace std::chrono;
    return duration<double, std::milli>(steady_clock::now().time_since_epoch()).count();
}

std::string fmt(double v, int digits = 1) {
    char buf[32];
    std::snprintf(buf, sizeof buf, "%.*f", digits, v);
    return buf;
}

double percentile(const std::vector<double>& sorted, double p) {
    return sorted.empty() ? 0 : sorted[std::min(sorted.size() - 1, static_cast<size_t>(p * static_cast<double>(sorted.size())))];
}

rpc::Strings stats(const std::string& node) {
    const rpc::Reply r = rpc::Client(node, 1000).call("stats");
    return r.ok && r.values.size() >= 4 ? r.values : rpc::Strings{};
}

bool isDynamicCluster(const Args& a) {
    if (a.mode == "dynamic") return true;
    if (a.mode == "full") return false;
    if (a.lb.empty()) return false;
    const rpc::Reply r = rpc::Client(a.lb, 500).call("cluster-status");
    return r.ok;
}

bool convergedDynamic(const std::string& lb) {
    const rpc::Reply cs = rpc::Client(lb, 1000).call("cluster-status");
    if (!cs.ok || cs.values.size() < 4 || cs.values[0] != "OK") return false;
    const rpc::Reply gm = rpc::Client(lb, 1000).call("get-map");
    if (!gm.ok) return false;
    SlotMap m;
    if (!SlotMap::deserialize(gm.values, 0, m)) return false;

    // Group shared slots by (primary, replica) pair and compare slot-digests!
    std::map<std::pair<std::string, std::string>, std::vector<int>> pairs;
    for (int s = 0; s < kTotalSlots; ++s) {
        const SlotInfo& si = m.at(s);
        if (si.state == SlotState::Unavailable) return false;
        for (const auto& id : si.replicas) pairs[{si.primary, id}].push_back(s);
    }
    for (const auto& [pr, slots] : pairs) {
        const std::string pAddr = m.addressOf(pr.first);
        const std::string rAddr = m.addressOf(pr.second);
        const std::string rangeStr = encodeSlotRanges(slots);
        const rpc::Reply dp = rpc::Client(pAddr, 1000).call("slot-digests", {rangeStr});
        const rpc::Reply dr = rpc::Client(rAddr, 1000).call("slot-digests", {rangeStr});
        if (!dp.ok || !dr.ok || dp.values.size() < 2 || dr.values.size() < 2) return false;
        if (dp.values[0] != std::to_string(m.mapVersion) || dr.values[0] != std::to_string(m.mapVersion)) return false;
        if (dp.values[1] != dr.values[1]) return false;
    }
    return true;
}

bool convergedFull(const std::vector<std::string>& nodes) {
    std::set<std::string> digests;
    for (const std::string& n : nodes) {
        const rpc::Strings s = stats(n);
        if (s.empty()) return false;
        digests.insert(s[3]);
    }
    return digests.size() == 1;
}

bool converged(const Args& a) {
    return isDynamicCluster(a) ? convergedDynamic(a.lb) : convergedFull(a.nodes);
}

double waitConverged(const Args& a, double timeoutMs = 60000) {
    const double start = nowMs();
    for (; nowMs() - start < timeoutMs; sleepMs(10)) {
        if (converged(a)) return nowMs() - start;
    }
    return -1;
}

// --- commands -------------------------------------------------------------------

int fill(const Args& a) {
    const double start = nowMs();
    std::atomic<long long> errors{0};
    runThreads(a.clients, [&](long long c) {
        rpc::Client lb(a.lb);
        for (long long i = c; i < a.keys; i += a.clients) {
            errors += !lb.call("put", {"key:" + std::to_string(i), "v" + std::to_string(i)}).ok;
        }
    });
    std::printf("fill: %lld keys in %.0f ms, %lld errors\n", a.keys, nowMs() - start, errors.load());
    return errors ? 1 : 0;
}

int load(const Args& a) {
    std::vector<std::vector<double>> latencies(static_cast<size_t>(a.clients));
    std::atomic<long long> errors{0};
    const double end = nowMs() + a.seconds * 1000;
    runThreads(a.clients, [&](long long c) {
        rpc::Client lb(a.lb);
        std::mt19937_64 rnd(static_cast<uint64_t>(c));
        std::uniform_real_distribution<double> coin(0, 1);
        for (double t0 = nowMs(); t0 < end; t0 = nowMs()) {
            const std::string key = "key:" + std::to_string(rnd() % static_cast<uint64_t>(a.keys));
            const rpc::Reply r =
                coin(rnd) < a.reads ? lb.call("get", {key}) : lb.call("put", {key, std::string(16, 'x')});
            if (r.ok) latencies[static_cast<size_t>(c)].push_back(nowMs() - t0);
            else ++errors;
        }
    });
    std::vector<double> all;
    for (const auto& v : latencies) all.insert(all.end(), v.begin(), v.end());
    if (all.empty()) {
        std::fprintf(stderr, "load: no successful requests (%lld errors)\n", errors.load());
        return 1;
    }
    std::sort(all.begin(), all.end());
    const double ops = static_cast<double>(all.size()) / a.seconds, p50 = percentile(all, 0.5),
                 p99 = percentile(all, 0.99);
    std::printf("load: %lld clients, %.0f ops/s, p50 %.3f ms, p99 %.3f ms, %lld errors\n", a.clients, ops, p50, p99,
                errors.load());
    writeRows(a, "label,clients,ops_per_s,p50_ms,p99_ms,errors",
              {std::to_string(a.clients) + "," + fmt(ops, 0) + "," + fmt(p50, 3) + "," + fmt(p99, 3) + "," +
               std::to_string(errors.load())});
    return 0;
}

// locate has a fixed first replica and appends additional (id, address) pairs.
// A partial placement would bias both the stale rate and the convergence time.
bool locateCopies(rpc::Client& lb, const std::string& key, size_t expected,
                  std::string& primary, std::vector<std::string>& replicas) {
    const auto loc = lb.call("locate", {key});
    const auto& v = loc.values;
    if (!loc.ok || v.size() != 8 + 2 * (expected - 1) || v[7] != "ACTIVE" || v[2].empty()) {
        std::fprintf(stderr, "locate %s failed or placement incomplete: %s\n", key.c_str(), loc.error.c_str());
        return false;
    }
    primary = v[2];
    replicas = {v[4]};
    for (size_t i = 9; i < v.size(); i += 2) replicas.push_back(v[i]);
    if (std::find(replicas.begin(), replicas.end(), "") != replicas.end()) {
        std::fprintf(stderr, "locate %s: missing replica address\n", key.c_str());
        return false;
    }
    return true;
}

bool validRead(const rpc::Reply& r, const char* method) {
    if (r.ok && r.values.size() >= 2 && (r.values[0] == "0" || r.values[0] == "1")) return true;
    std::fprintf(stderr, "%s failed: %s\n", method, r.ok ? "invalid reply" : r.error.c_str());
    return false;
}

int stale(const Args& a) {
    const bool dyn = a.mode == "dynamic";
    rpc::Client lb(a.lb);
    std::vector<std::string> rows;
    for (const std::string& d : split(a.delays, ',')) {
        long long delay = 0, oldLb = 0, oldRep = 0, replicaReads = 0;
        if (!parseInt(d, delay) || delay < 0) {
            std::fprintf(stderr, "stale: invalid delay %s\n", d.c_str());
            return 2;
        }
        for (long long i = 0; i < a.samples; ++i) {
            const std::string key = "stale:" + std::to_string(i % 100);
            const std::string value = d + ":" + std::to_string(i) + ":" + std::to_string(wallMs());
            const rpc::Reply put = lb.call("put", {key, value});
            if (!put.ok) {
                std::fprintf(stderr, "stale: put failed: %s\n", put.error.c_str());
                return 1;
            }
            sleepMs(delay);
            const rpc::Reply r = lb.call("get", {key});
            if (!validRead(r, "get")) return 1;
            oldLb += (r.values[0] != "1" || r.values[1] != value);
            if (dyn) {
                std::string primary;
                std::vector<std::string> replicas;
                if (!locateCopies(lb, key, a.replicas, primary, replicas)) return 1;
                for (const auto& addr : replicas) {
                    const auto lr = rpc::Client(addr, 500).call("local-get", {key});
                    if (!validRead(lr, "local-get")) return 1;
                    ++replicaReads;
                    oldRep += (lr.values[0] != "1" || lr.values[1] != value);
                }
            }
        }
        const double pctLb = 100.0 * static_cast<double>(oldLb) / static_cast<double>(a.samples);
        if (dyn) {
            const double pctRep = 100.0 * static_cast<double>(oldRep) / static_cast<double>(replicaReads);
            rows.push_back(d + "," + std::to_string(a.samples) + "," + std::to_string(oldLb) + "," + fmt(pctLb) +
                           "," + fmt(pctRep) + ",0");
            std::printf("stale: delay %4lld ms -> LB %5.1f%%, replica local-get %5.1f%% stale (%lld replica reads)\n",
                        delay, pctLb, pctRep, replicaReads);
        } else {
            rows.push_back(d + "," + std::to_string(a.samples) + "," + std::to_string(oldLb) + "," + fmt(pctLb));
            std::printf("stale: delay %4lld ms -> %5.1f%% stale reads\n", delay, pctLb);
        }
    }
    writeRows(a, dyn ? "label,delay_ms,reads,stale,stale_pct,replica_stale_pct,rpc_errors"
                     : "label,delay_ms,reads,stale,stale_pct",
              rows);
    return 0;
}

int propagation(const Args& a) {
    const bool dyn = a.mode == "dynamic";
    std::vector<rpc::Client> clients;
    if (!dyn) for (const auto& n : a.nodes) clients.emplace_back(n);
    rpc::Client lb(a.lb);
    std::vector<std::string> rows;
    std::vector<double> last;
    const char* method = dyn ? "local-get" : "get";

    for (long long k = 0; k < a.keys; ++k) {
        const std::string key = "prop:" + std::to_string(wallMs()) + ":" + std::to_string(k);
        if (dyn) {
            std::string primary;
            std::vector<std::string> replicas;
            if (!locateCopies(lb, key, a.replicas, primary, replicas)) return 1;
            clients.clear();
            for (const auto& addr : replicas) clients.emplace_back(addr);
        }
        const size_t writer = dyn ? clients.size() : static_cast<size_t>(k) % clients.size();
        const size_t expected = dyn ? clients.size() : clients.size() - 1;
        const double start = nowMs();
        const auto put = (dyn ? lb : clients[writer]).call("put", {key, "v"});
        if (!put.ok) {
            std::fprintf(stderr, "propagation: put failed: %s\n", put.error.c_str());
            return 1;
        }
        std::vector<double> seen;
        std::vector<bool> has(clients.size(), false);
        while (seen.size() < expected && nowMs() - start < 30000) {
            for (size_t i = 0; i < clients.size(); ++i) {
                if (i == writer || has[i]) continue;
                const auto r = clients[i].call(method, {key});
                if (!validRead(r, method)) return 1;
                if (r.values[0] == "1" && r.values[1] == "v") {
                    has[i] = true;
                    seen.push_back(nowMs() - start);
                }
            }
            if (dyn && seen.size() < expected) sleepMs(2);
        }
        if (seen.size() != expected) {
            std::fprintf(stderr, "propagation: timeout for %s (%zu/%zu copies)\n", key.c_str(), seen.size(), expected);
            return 1;
        }
        for (size_t rank = 0; rank < seen.size(); ++rank) {
            rows.push_back(std::to_string(k) + "," + std::to_string(rank + 1) + "," + fmt(seen[rank]));
        }
        last.push_back(seen.back());
    }
    writeRows(a, "label,key,rank,ms", rows);
    std::sort(last.begin(), last.end());
    std::printf("propagation: converged after median %.0f ms, p95 %.0f ms (%zu keys)\n", percentile(last, 0.5),
                percentile(last, 0.95), last.size());
    return 0;
}

int recovery(const Args& a) {
    std::vector<std::string> rows;
    const double start = nowMs();
    long long keys = 0;
    bool done = false;
    double t = 0;
    while (!done && (t = nowMs() - start) < 60000) {
        done = converged(a);
        const rpc::Strings s = stats(a.node);
        keys = 0;
        if (!s.empty()) parseInt(s[1], keys);
        rows.push_back(fmt(t, 0) + "," + std::to_string(keys));
        if (!done) sleepMs(20);
    }
    writeRows(a, "label,t_ms,keys", rows);
    std::printf("recovery: %s has %lld keys, %s after %.0f ms\n", a.node.c_str(), keys,
                done ? "converged" : "NOT converged", t);
    return done ? 0 : 1;
}

int conflict(const Args& a) {
    const bool dyn = isDynamicCluster(a);
    std::atomic<size_t> ready{0};
    std::atomic<long long> errors{0};
    runThreads(static_cast<long long>(a.nodes.size()), [&](long long i) {
        rpc::Client node(a.nodes[static_cast<size_t>(i)]);
        node.call("ping");
        ++ready;
        while (ready < a.nodes.size()) std::this_thread::yield();
        for (long long k = 0; k < a.keys; ++k) {
            errors += !node.call("put", {"conflict:" + std::to_string(k), "from-" + std::to_string(i)}).ok;
        }
    });
    if (errors) {
        std::fprintf(stderr, "conflict: %lld writes failed\n", errors.load());
        return 1;
    }
    const double ms = waitConverged(a);
    if (ms < 0) {
        std::fprintf(stderr, "conflict: timed out waiting for convergence\n");
        return 1;
    }
    long long differ = 0;
    if (dyn) {
        rpc::Client lb(a.lb);
        for (long long k = 0; k < a.keys; k += 10) {
            const std::string key = "conflict:" + std::to_string(k);
            std::string primary;
            std::vector<std::string> replicas;
            if (!locateCopies(lb, key, a.replicas, primary, replicas)) return 1;
            const auto r1 = rpc::Client(primary).call("local-get", {key});
            if (!validRead(r1, "local-get") || r1.values[0] != "1") return 1;
            bool mismatch = false;
            for (const auto& addr : replicas) {
                const auto r2 = rpc::Client(addr).call("local-get", {key});
                if (!validRead(r2, "local-get")) return 1;
                mismatch |= r2.values[0] != "1" || r1.values[1] != r2.values[1];
            }
            differ += mismatch;
        }
    } else {
        std::vector<rpc::Client> clients;
        for (const std::string& n : a.nodes) clients.emplace_back(n);
        for (long long k = 0; k < a.keys; k += 10) {
            std::set<std::string> values;
            for (rpc::Client& c : clients) {
                const rpc::Reply r = c.call("get", {"conflict:" + std::to_string(k)});
                values.insert(r.ok ? r.values[1] : "?");
            }
            differ += values.size() > 1;
        }
    }
    std::printf("conflict: converged after %.0f ms, %lld sampled keys still differ\n", ms, differ);
    writeRows(a, "label,keys,converge_ms,keys_differing",
              {std::to_string(a.keys) + "," + fmt(ms, 0) + "," + std::to_string(differ)});
    return 0;
}

} // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        std::fprintf(stderr, "usage: kvbench fill|load|stale|propagation|recovery|conflict [options]\n");
        return 2;
    }
    const Options o(argc, argv, 2);
    Args a{};
    a.lb = o.text("--lb", "127.0.0.1:8000");
    a.mode = o.text("--mode");
    a.nodes = split(o.text("--nodes"), ',');
    a.node = o.text("--node");
    a.label = o.text("--label");
    a.out = o.text("--out");
    a.delays = o.text("--delays", "0,10,20,50,100,200,500");
    a.keys = std::max(1LL, o.number("--keys", 1000));
    a.clients = std::max(1LL, o.number("--clients", 4));
    a.samples = std::max(1LL, o.number("--samples", 200));
    const std::string cmd = argv[1];
    if (cmd == "fill") return fill(a);
    if (cmd == "load") {
        auto parseNumber = [](const std::string& text, double& value) {
            char* end = nullptr;
            value = std::strtod(text.c_str(), &end);
            return end != text.c_str() && *end == '\0' && std::isfinite(value);
        };
        if (!parseNumber(o.text("--seconds", "5"), a.seconds) || a.seconds <= 0 ||
            !std::isfinite(a.seconds * 1000) || !parseNumber(o.text("--reads", "0.5"), a.reads) ||
            a.reads < 0 || a.reads > 1 || !o.positional().empty()) {
            std::fprintf(stderr, "load: --seconds must be positive and --reads must be in [0,1]\n");
            return 2;
        }
        return load(a);
    }
    // Pin the mode for the run. A transient failure must not switch the
    // benchmark to a different placement model halfway through a measurement.
    a.mode = isDynamicCluster(a) ? "dynamic" : "full";
    if (a.mode == "dynamic" && (cmd == "stale" || cmd == "propagation" || cmd == "conflict")) {
        const auto status = rpc::Client(a.lb).call("cluster-status");
        long long count = 0;
        if (!status.ok || status.values.size() < 4 || !parseInt(status.values[2], count) || count < 0) {
            std::fprintf(stderr, "%s: cannot determine replica count\n", cmd.c_str());
            return 1;
        }
        if (count == 0) {
            std::fprintf(stderr, "%s: replica measurements require --replicas 1 or higher\n", cmd.c_str());
            return 2;
        }
        a.replicas = static_cast<size_t>(count);
    }
    if (cmd == "stale") return stale(a);
    if ((cmd == "conflict" || ((cmd == "propagation" || cmd == "recovery") && a.mode == "full")) &&
        a.nodes.size() < 2) {
        std::fprintf(stderr, "%s needs --nodes A,B,...\n", cmd.c_str());
        return 2;
    }
    if (cmd == "propagation") return propagation(a);
    if (cmd == "recovery") return recovery(a);
    if (cmd == "conflict") return conflict(a);
    std::fprintf(stderr, "unknown command %s\n", cmd.c_str());
    return 2;
}
