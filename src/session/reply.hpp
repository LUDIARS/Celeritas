// Domain: session
#pragma once

#include "inbound.hpp"

namespace celeritas {

/** 接続か Node がもう無ければ、何もしない。 */
struct Reply::State {
    State(std::weak_ptr<detail::Inbound> to, detail::Inbound::ExchangePtr about)
        : inbound(std::move(to)), exchange(std::move(about)) {}
    State(const State&) = delete;
    State& operator=(const State&) = delete;
    ~State();

    /** 最初の答えだけを通す。 */
    [[nodiscard]] bool claim() const {
        return exchange->open && !exchange->answered.exchange(true);
    }
    [[nodiscard]] std::shared_ptr<detail::Inbound> target() const {
        return exchange->open ? inbound.lock() : nullptr;
    }

    const std::weak_ptr<detail::Inbound> inbound;
    const detail::Inbound::ExchangePtr exchange;
};

} // namespace celeritas
