// kv: the client. One-shot commands or an interactive prompt.
//
//   kv put KEY VALUE         write (through the load balancer)
//   kv get KEY               read
//   kv del KEY               delete
//   kv locate KEY            show slot, primary, replica, epoch (dynamic mode)
//   kv local-get NODE KEY    read directly from NODE's local RAM without forwarding
//   kv status                cluster status (auto-detects full vs dynamic mode)
//   kv transfer-status       migration progress and history (dynamic mode)
//   kv leave NODE_ID         gracefully drain and remove a node (dynamic mode)
//   kv                       no command: interactive prompt ("> "), type "help"
//
// --lb HOST:PORT picks the load balancer (default 127.0.0.1:8000);
// --port P is short for --lb 127.0.0.1:P;
// --node HOST:PORT talks to one node directly.
#include <unistd.h>

#include <cstdio>
#include <iostream>
#include <map>
#include <set>
#include <sstream>

#include "options.h"
#include "rpc.h"

using namespace kv;

namespace {

const char* const kHelp =
    "commands:\n"
    "  put KEY VALUE        write KEY (the value is the rest of the line)\n"
    "  get KEY              read KEY; prints value and routing/role metadata\n"
    "  del KEY              delete KEY\n"
    "  locate KEY           show slot, primary, replica, epoch (dynamic mode)\n"
    "  local-get NODE KEY   read KEY from NODE's local RAM (id like n4 or host:port)\n"
    "  status               cluster membership, slots, keys, health\n"
    "  transfer-status      show active and recent slot migrations\n"
    "  leave NODE_ID        drain slots and remove node from cluster\n"
    "  help                 this list\n"
    "  quit                 leave (also exit, or Ctrl-D)\n";

int fail(const rpc::Reply& r) {
    std::fprintf(stderr, "error: %s\n", r.error.c_str());
    return 1;
}

int put(rpc::Client& target, const std::string& key, const std::string& value) {
    const rpc::Reply r = target.call("put", {key, value});
    if (!r.ok) return fail(r);
    if (r.values.size() >= 6) {
        std::printf("OK (via %s, served %s, slot %s, role %s, epoch %s, req %s)\n", r.values[1].c_str(),
                    r.values[0].c_str(), r.values[2].c_str(), r.values[3].c_str(), r.values[4].c_str(),
                    r.values[5].c_str());
    } else {
        std::printf("OK (node %s)\n", r.values[0].c_str());
    }
    return 0;
}

int del(rpc::Client& target, const std::string& key) {
    const rpc::Reply r = target.call("delete", {key});
    if (!r.ok) return fail(r);
    if (r.values.size() >= 6) {
        std::printf("OK (via %s, served %s, slot %s, role %s, epoch %s, req %s)\n", r.values[1].c_str(),
                    r.values[0].c_str(), r.values[2].c_str(), r.values[3].c_str(), r.values[4].c_str(),
                    r.values[5].c_str());
    } else {
        std::printf("OK (node %s)\n", r.values[0].c_str());
    }
    return 0;
}

int get(rpc::Client& target, const std::string& key) {
    const rpc::Reply r = target.call("get", {key});
    if (!r.ok) return fail(r);
    const char* val = (r.values[0] == "1") ? r.values[1].c_str() : "(nil)";
    if (r.values.size() >= 8) {
        std::printf("%s   (via %s, served %s, slot %s, role %s, epoch %s, req %s)\n", val, r.values[3].c_str(),
                    r.values[2].c_str(), r.values[4].c_str(), r.values[5].c_str(), r.values[6].c_str(),
                    r.values[7].c_str());
    } else {
        std::printf("%s   (node %s)\n", val, r.values[2].c_str());
    }
    return 0;
}

int locate(rpc::Client& target, const std::string& key) {
    const rpc::Reply r = target.call("locate", {key});
    if (!r.ok) return fail(r);
    if (r.values.size() < 8) {
        std::fprintf(stderr, "error: bad locate reply\n");
        return 1;
    }
    std::string copies = r.values[3].empty() ? "-" : r.values[3] + " (" + r.values[4] + ")";
    for (size_t i = 8; i + 1 < r.values.size(); i += 2)
        copies += ", " + r.values[i] + " (" + r.values[i + 1] + ")";
    std::printf("key %s -> slot %s | primary %s (%s) | replica %s | epoch %s | mapVersion %s | state %s\n",
                key.c_str(), r.values[0].c_str(), r.values[1].empty() ? "-" : r.values[1].c_str(),
                r.values[2].empty() ? "-" : r.values[2].c_str(), copies.c_str(), r.values[5].c_str(), r.values[6].c_str(),
                r.values[7].c_str());
    return 0;
}

std::string resolveNodeAddr(const std::string& lb, const std::string& nodeOrAddr) {
    if (nodeOrAddr.find(':') != std::string::npos) return nodeOrAddr;
    const rpc::Reply cs = rpc::Client(lb, 1000).call("cluster-status");
    if (cs.ok && cs.values.size() >= 4) {
        for (size_t i = 4; i + 6 < cs.values.size(); i += 7) {
            if (cs.values[i] == nodeOrAddr) return cs.values[i + 1];
        }
    }
    const rpc::Reply nodes = rpc::Client(lb, 1000).call("nodes");
    if (nodes.ok) {
        for (size_t i = 0; i + 1 < nodes.values.size(); i += 2) {
            const rpc::Reply s = rpc::Client(nodes.values[i], 500).call("stats");
            if (s.ok && !s.values.empty() && s.values[0] == nodeOrAddr) return nodes.values[i];
        }
    }
    return "";
}

int localGet(const std::string& lb, const std::string& nodeOrAddr, const std::string& key) {
    const std::string addr = resolveNodeAddr(lb, nodeOrAddr);
    if (addr.empty()) {
        std::fprintf(stderr, "error: cannot resolve node %s\n", nodeOrAddr.c_str());
        return 1;
    }
    const rpc::Reply r = rpc::Client(addr, 1000).call("local-get", {key});
    if (!r.ok) return fail(r);
    if (r.values.size() < 10) return 1;
    const char* val = (r.values[0] == "1") ? r.values[1].c_str() : "(nil)";
    std::printf("%s   (local node %s [%s], slot %s, role %s, epoch %s, tombstone %s, writeEpoch %s, ts %s)\n", val,
                r.values[3].c_str(), addr.c_str(), r.values[4].c_str(), r.values[5].c_str(), r.values[6].c_str(),
                r.values[2].c_str(), r.values[7].c_str(), r.values[8].c_str());
    return 0;
}

int transferStatus(const std::string& lb) {
    const rpc::Reply r = rpc::Client(lb, 1000).call("transfer-status");
    if (!r.ok) return fail(r);
    if (r.values.size() < 8) return 1;
    if (r.values[0] == "ACTIVE") {
        std::printf("active: %s (%s) %s -> %s slots=%s phase=%s\n", r.values[1].c_str(), r.values[2].c_str(),
                    r.values[3].c_str(), r.values[4].c_str(), r.values[5].c_str(), r.values[6].c_str());
    } else {
        std::printf("active: none (IDLE)\n");
    }
    long long hCount = 0;
    parseInt(r.values[7], hCount);
    if (hCount > 0) {
        std::printf("recent transfers (%lld):\n", hCount);
        for (size_t i = 8; i + 8 < r.values.size(); i += 9) {
            std::printf("  %s %-9s %s -> %s  slots=%-4s entries=%-6s bytes=%-8s %sms  %s\n", r.values[i].c_str(),
                        r.values[i + 1].c_str(), r.values[i + 2].c_str(), r.values[i + 3].c_str(),
                        r.values[i + 4].c_str(), r.values[i + 5].c_str(), r.values[i + 6].c_str(),
                        r.values[i + 7].c_str(), r.values[i + 8].c_str());
        }
    }
    return 0;
}

int statusDynamic(const rpc::Reply& cs, const std::string& lb) {
    const std::string& health = cs.values[0];
    const std::string& mapVer = cs.values[1];
    const std::string& replicas = cs.values[2];
    std::printf("cluster: %s | mapVersion=%s | replicas=%s (RF=%lld)\n", health.c_str(), mapVer.c_str(),
                replicas.c_str(), std::stoll(replicas) + 1);
    std::printf("%-5s %-20s %-11s %7s %7s %7s %7s %6s %8s\n", "id", "address", "state", "pSlots", "rSlots", "pKeys",
                "rKeys", "tomb", "leaseMs");
    size_t ready = 0, total = 0;
    for (size_t i = 4; i + 6 < cs.values.size(); i += 7) {
        ++total;
        const std::string& id = cs.values[i];
        const std::string& addr = cs.values[i + 1];
        const std::string& state = cs.values[i + 3];
        const std::string& pSlots = cs.values[i + 4];
        const std::string& rSlots = cs.values[i + 5];
        const std::string& lease = cs.values[i + 6];
        if (state == "READY") ++ready;

        std::string pKeys = "-", rKeys = "-", tomb = "-";
        if (state != "DOWN") {
            const rpc::Reply s = rpc::Client(addr, 500).call("stats");
            if (s.ok && s.values.size() >= 12) {
                pKeys = s.values[4];
                rKeys = s.values[5];
                tomb = s.values[6];
            }
        }
        std::printf("%-5s %-20s %-11s %7s %7s %7s %7s %6s %8s\n", id.c_str(), addr.c_str(), state.c_str(),
                    pSlots.c_str(), rSlots.c_str(), pKeys.c_str(), rKeys.c_str(), tomb.c_str(), lease.c_str());
    }
    std::printf("%zu of %zu nodes READY\n", ready, total);
    const rpc::Reply ts = rpc::Client(lb, 500).call("transfer-status");
    if (ts.ok && ts.values.size() >= 8 && ts.values[0] == "ACTIVE") {
        std::printf("migration: %s (%s) %s -> %s slots=%s phase=%s\n", ts.values[1].c_str(), ts.values[2].c_str(),
                    ts.values[3].c_str(), ts.values[4].c_str(), ts.values[5].c_str(), ts.values[6].c_str());
    }
    return 0;
}

int status(const std::string& lb) {
    const rpc::Reply cs = rpc::Client(lb, 1000).call("cluster-status");
    if (cs.ok && cs.values.size() >= 4) return statusDynamic(cs, lb);

    const rpc::Reply reply = rpc::Client(lb).call("nodes");
    if (!reply.ok) return fail(reply);
    const rpc::Strings& nodes = reply.values;
    std::set<std::string> digests;
    std::map<std::string, std::vector<std::string>> byId;
    size_t reachable = 0;
    std::printf("%-22s%-7s%-6s%8s  %s\n", "node", "state", "id", "keys", "digest");
    for (size_t i = 0; i + 1 < nodes.size(); i += 2) {
        const std::string& addr = nodes[i];
        const rpc::Reply s = rpc::Client(addr, 1000).call("stats");
        if (!s.ok || s.values.size() < 4) {
            std::printf("%-22s%-7s%-6s%8s  %s\n", addr.c_str(), "DOWN", "-", "-", "no answer within 1 s");
            continue;
        }
        ++reachable;
        digests.insert(s.values[3]);
        byId[s.values[0]].push_back(addr);
        std::printf("%-22s%-7s%-6s%8s  %s%s\n", addr.c_str(), "up", s.values[0].c_str(), s.values[1].c_str(),
                    s.values[3].c_str(), nodes[i + 1] == "1" ? "" : "  (the LB still sees it as down)");
    }
    const size_t total = nodes.size() / 2;
    std::string duplicates;
    for (const auto& [id, addrs] : byId) {
        if (addrs.size() < 2) continue;
        std::string list;
        for (const std::string& a : addrs) list += (list.empty() ? "" : ", ") + a;
        duplicates += "ERROR: id " + id + " is used by " + std::to_string(addrs.size()) + " nodes (" + list +
                      "): give every node its own --id\n";
    }
    if (reachable == 0) {
        std::printf("no node is reachable\n");
        return 1;
    }
    std::printf("%zu of %zu nodes reachable", reachable, total);
    if (!duplicates.empty()) {
        std::printf("\n%s", duplicates.c_str());
        return 1;
    }
    if (reachable == 1) std::printf("\n");
    else if (digests.size() == 1) std::printf("; all %zu hold the same data\n", reachable);
    else std::printf("; not in sync yet: %zu different versions of the data (normal right after a write: run status again)\n",
                     digests.size());
    return 0;
}

int leaveNode(const std::string& lb, const std::string& nodeId) {
    const rpc::Reply r = rpc::Client(lb, 35000).call("leave", {nodeId});
    if (!r.ok) return fail(r);
    std::printf("node %s left cleanly (%s)\n", nodeId.c_str(), r.values.empty() ? "DOWN" : r.values[0].c_str());
    return 0;
}

int repl(const std::string& lb, const std::string& target) {
    const bool tty = isatty(STDIN_FILENO);
    rpc::Client client(target);
    if (tty) std::printf("gossipkv client, connected to %s\n%s\n", target.c_str(), kHelp);
    std::string line;
    while (true) {
        if (tty) {
            std::printf("> ");
            std::fflush(stdout);
        }
        if (!std::getline(std::cin, line)) break;
        std::istringstream in(line);
        std::string cmd, a1, a2;
        in >> cmd >> a1;
        if (cmd.empty()) continue;
        if (cmd == "quit" || cmd == "exit") break;
        if (cmd == "help") {
            std::printf("%s", kHelp);
        } else if (cmd == "put" && !a1.empty()) {
            std::string value;
            std::getline(in >> std::ws, value);
            if (value.empty()) std::printf("usage: put KEY VALUE\n");
            else put(client, a1, value);
        } else if (cmd == "get" && !a1.empty()) {
            get(client, a1);
        } else if (cmd == "del" && !a1.empty()) {
            del(client, a1);
        } else if (cmd == "locate" && !a1.empty()) {
            locate(client, a1);
        } else if (cmd == "local-get" && !a1.empty() && (in >> a2)) {
            localGet(lb, a1, a2);
        } else if (cmd == "status") {
            status(lb);
        } else if (cmd == "transfer-status") {
            transferStatus(lb);
        } else if (cmd == "leave" && !a1.empty()) {
            leaveNode(lb, a1);
        } else {
            std::printf("unknown command or missing argument; type help\n");
        }
    }
    return 0;
}

} // namespace

int main(int argc, char** argv) {
    const Options o(argc, argv, 1);
    const std::vector<std::string>& args = o.positional();
    const std::string port = o.text("--port");
    const std::string lb = o.text("--lb", port.empty() ? "127.0.0.1:8000" : "127.0.0.1:" + port);
    const std::string target = o.text("--node", lb);
    if (args.empty()) return repl(lb, target);

    const std::string& cmd = args[0];
    rpc::Client client(target);
    if (cmd == "put" && args.size() == 3) return put(client, args[1], args[2]);
    if (cmd == "get" && args.size() == 2) return get(client, args[1]);
    if (cmd == "del" && args.size() == 2) return del(client, args[1]);
    if (cmd == "locate" && args.size() == 2) return locate(client, args[1]);
    if (cmd == "local-get" && args.size() == 3) return localGet(lb, args[1], args[2]);
    if (cmd == "status" && args.size() == 1) return status(lb);
    if (cmd == "transfer-status" && args.size() == 1) return transferStatus(lb);
    if (cmd == "leave" && args.size() == 2) return leaveNode(lb, args[1]);
    std::fprintf(stderr,
                 "usage: kv [--lb HOST:PORT | --port P] [--node HOST:PORT]\n"
                 "          [put KEY VALUE | get KEY | del KEY | locate KEY | local-get NODE KEY |\n"
                 "           status | transfer-status | leave NODE_ID]\n%s",
                 kHelp);
    return 2;
}
