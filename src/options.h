#pragma once
// Tiny command-line helper shared by the programs: "--name value" pairs.

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <string>

#include "common.h"

namespace kv {

class Options {
public:
    // Parses argv[first..]: "--name value" pairs and flags in `flags`
    // (stored with the value "1"); anything else goes to positional().
    Options(int argc, char** argv, int first, std::vector<std::string> flags = {}) {
        for (int i = first; i < argc; ++i) {
            const std::string arg = argv[i];
            const bool isFlag = std::find(flags.begin(), flags.end(), arg) != flags.end();
            if (arg.rfind("--", 0) == 0 && (isFlag || i + 1 < argc)) values_[arg] = isFlag ? "1" : argv[++i];
            else positional_.push_back(arg);
        }
    }
    std::string text(const std::string& name, const std::string& fallback = "") const {
        const auto it = values_.find(name);
        return it == values_.end() ? fallback : it->second;
    }
    long long number(const std::string& name, long long fallback) const {
        long long v = fallback;
        if (values_.count(name) && !parseInt(values_.at(name), v)) {
            std::fprintf(stderr, "%s needs a number\n", name.c_str());
            std::exit(2);
        }
        return v;
    }
    const std::vector<std::string>& positional() const { return positional_; }

private:
    std::map<std::string, std::string> values_;
    std::vector<std::string> positional_;
};

// For a clean shutdown on SIGINT / SIGTERM: block them at the start of
// main (threads started later inherit the mask), then wait for one.
void blockStopSignals();
void waitForStopSignal();

} // namespace kv
