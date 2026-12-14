// kvnode: one data node.
//
//   kvnode --id n1 --port 8001 --lb 127.0.0.1:8000
#include <cstdio>

#include "node.h"
#include "options.h"

int main(int argc, char** argv) {
    kv::blockStopSignals();
    const kv::Options o(argc, argv, 1);
    kv::NodeConfig c;
    c.id = o.text("--id", "n1");
    c.host = o.text("--host", "127.0.0.1");
    c.port = static_cast<uint16_t>(o.number("--port", 8001));
    c.lb = o.text("--lb", o.text("--coord"));
    c.rounds = static_cast<int>(o.number("--rounds", 3));
    c.gossipMs = static_cast<int>(o.number("--gossip-ms", 100));
    c.syncMs = static_cast<int>(o.number("--sync-ms", 1000));
    c.heartbeatMs = static_cast<int>(o.number("--heartbeat-ms", 250));
    if (!o.positional().empty() || c.lb.empty()) {
        std::fprintf(stderr,
                     "usage: kvnode --id ID --port PORT --lb HOST:PORT [--host H]\n"
                     "              [--rounds N] [--gossip-ms MS] [--sync-ms MS] [--heartbeat-ms MS]\n");
        return 2;
    }

    kv::Node node(c);
    std::string error;
    if (!node.listen(error)) {
        std::fprintf(stderr, "kvnode: %s\n", error.c_str());
        return 1;
    }
    std::fprintf(stderr, "node %s listening on %s (dynamic, incarnation=%llu)\n",
                 c.id.c_str(), node.address().c_str(), static_cast<unsigned long long>(node.incarnation()));
    node.start();
    kv::waitForStopSignal();
    node.stop();
    return 0;
}
