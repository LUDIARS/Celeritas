// Domain: verification
// つながった 2 つの Node。Node の試験が共有する。
#pragma once

#include "station.hpp"

#include <utility>

namespace celeritas::test {

/** 受ける側 (beta) と、呼ぶ側 (alpha)。alpha は待ち受けない。 */
struct Pair {
    Station provider{"beta"};
    Station caller{"alpha"};
    void open(Route route) {
        provider.open(route);
        caller.options.local = false;
        open_caller();
    }
    void open_caller() {
        auto started = Node::start(caller.options);
        CHECK(started.node != nullptr);
        caller.node = std::move(started.node);
    }
    Peer peer() const { return caller.to(provider); }
};

} // namespace celeritas::test
