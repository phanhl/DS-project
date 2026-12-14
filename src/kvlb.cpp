// kvlb: the load balancer (and coordinator in --mode dynamic).
//
//   kvlb --port 8000 --nodes 127.0.0.1:8001,...,127.0.0.1:8005 [--host 127.0.0.1] [--check-ms 500]
//        [--mode full|dynamic] [--replicas 1] [--meta-file PATH] [--require-meta]
//        [--lease-ms 2500] [--suspect-failures 3] [--rebalance-delay-ms 5000]
#include <cstdio>

#include "common.h"
#include "lb.h"
#include "options.h"

int main(int argc, char** argv) {
    kv::blockStopSignals();
    const kv::Options o(argc, argv, 1, {"--require-meta", "--check-meta"});
    const bool checkMeta = o.text("--check-meta") == "1";
    const std::string modeStr = o.text("--mode", "full");
    kv::ClusterMode mode = kv::ClusterMode::Full;
    if (!kv::parseMode(modeStr, mode) || !o.positional().empty() || (checkMeta && mode != kv::ClusterMode::Dynamic)) {
        std::fprintf(stderr,
                     "usage: kvlb [--nodes HOST:PORT,...] [--port 8000] [--host H] [--check-ms MS]\n"
                     "            [--mode full|dynamic] [--replicas N] [--meta-file PATH] [--require-meta | --check-meta]\n"
                     "            [--lease-ms MS] [--suspect-failures N] [--rebalance-delay-ms MS]\n");
        return 2;
    }
    const std::vector<std::string> nodes = kv::split(o.text("--nodes"), ',');
    if (mode == kv::ClusterMode::Full && nodes.empty()) {
        std::fprintf(stderr, "kvlb: --nodes is required in full mode\n");
        return 2;
    }
    const std::string host = o.text("--host", "127.0.0.1");
    const auto port = static_cast<uint16_t>(o.number("--port", 8000));
    const int checkMs = static_cast<int>(o.number("--check-ms", 500));

    std::unique_ptr<kv::LoadBalancer> lb;
    if (mode == kv::ClusterMode::Dynamic) {
        kv::CoordinatorConfig cc;
        const auto replicas = o.number("--replicas", 1);
        if (replicas < 0 || replicas >= kv::kTotalSlots) {
            std::fprintf(stderr, "kvlb: invalid --replicas\n");
            return 2;
        }
        cc.replicas = static_cast<int>(replicas);
        cc.expectedInitialNodes = static_cast<size_t>(std::max<long long>(0, o.number("--expected-nodes", static_cast<long long>(nodes.size()))));
        cc.checkMs = checkMs;
        cc.timeoutMs = static_cast<int>(o.number("--timeout-ms", 1000));
        cc.suspectFailures = static_cast<int>(o.number("--suspect-failures", 3));
        cc.leaseMs = static_cast<int>(o.number("--lease-ms", 2500));
        cc.rebalanceDelayMs = static_cast<int>(o.number("--rebalance-delay-ms", 5000));
        cc.migrationBatchSlots = static_cast<int>(o.number("--batch-slots", 512));
        cc.metaFile = o.text("--meta-file");
        cc.requireMeta = checkMeta || o.text("--require-meta") == "1";
        if (checkMeta) {
            std::string error;
            if (kv::Coordinator(cc).init(error)) return 0;
            std::fprintf(stderr, "kvlb: %s\n", error.c_str());
            return 1;
        }
        cc.log = true;
        lb = std::make_unique<kv::LoadBalancer>(cc, nodes);
    } else {
        lb = std::make_unique<kv::LoadBalancer>(nodes, checkMs, 1000, true);
    }

    std::string error;
    if (!lb->listen(host, port, error) || (lb->coordinator() && lb->coordinator()->isMetadataBlocked())) {
        std::fprintf(stderr, "kvlb: %s\n", error.c_str());
        return 1;
    }
    std::fprintf(stderr, "lb listening on %s:%u (mode=%s, %zu seed nodes)\n", host.c_str(), port, modeStr.c_str(),
                 nodes.size());
    lb->start();
    kv::waitForStopSignal();
    lb->stop();
    return 0;
}
