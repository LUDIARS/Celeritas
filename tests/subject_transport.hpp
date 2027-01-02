// Domain: verification
#pragma once

#include "session/connection_observer.hpp"

#include <portus/env.hpp>

#include <atomic>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <string_view>

namespace celeritas::test {

inline bool use_subject_shared_memory() {
    return portus::get_env("CELERITAS_TEST_SUBJECT_SHARED_MEMORY") == "1";
}

class SubjectTransport final : public detail::ConnectionObserver {
public:
    explicit SubjectTransport(bool observe) : observing_(observe) {
        if (observing_) detail::connection_observer.store(this);
    }
    ~SubjectTransport() override {
        if (observing_) detail::connection_observer.store(nullptr);
    }

    void negotiated(bool accepted, std::shared_ptr<const ConnectionState> generation,
                    std::string_view connection_id) noexcept override {
        try {
            const std::lock_guard lock(mutex_);
            auto& side = accepted ? accepted_expected_ : dialed_expected_;
            if (!generation || connection_id.empty() ||
                !side.emplace(std::move(generation), connection_id).second)
                failed_ = true;
        } catch (...) {
            failed_ = true;
        }
    }

    void opened(bool accepted, std::shared_ptr<const ConnectionState> generation,
                detail::ObservedTransport transport, std::string_view region_nonce) noexcept override {
        try {
            const std::lock_guard lock(mutex_);
            auto& side = accepted ? accepted_ : dialed_;
            if (!side.emplace(std::move(generation), std::pair{transport, std::string(region_nonce)}).second)
                failed_ = true;
        } catch (...) {
            failed_ = true;
        }
    }

    bool matches(bool shared) const {
        const std::lock_guard lock(mutex_);
        if (failed_ || accepted_expected_.empty()) return false;
        return indexed(accepted_expected_, accepted_, shared, true) &&
               indexed(dialed_expected_, dialed_, shared, false);
    }

    bool observed_accept(const std::weak_ptr<const ConnectionState>& generation) const {
        const std::lock_guard lock(mutex_);
        const auto state = generation.lock();
        return state && accepted_expected_.contains(state) && accepted_.contains(state);
    }

private:
    using Generation = std::shared_ptr<const ConnectionState>;
    using Expected = std::map<Generation, std::string>;
    using Generations = std::map<Generation, std::pair<detail::ObservedTransport, std::string>>;

    bool indexed(const Expected& expected, const Generations& observed,
                 bool shared, bool accepted) const {
        if (expected.size() != observed.size()) return false;
        std::map<std::string, std::string> pairs;
        std::set<std::string> regions;
        const auto route = shared ? detail::ObservedTransport::ring : detail::ObservedTransport::pipe;
        for (const auto& [generation, id] : expected) {
            const auto event = observed.find(generation);
            if (event == observed.end() || event->second.first != route) return false;
            const auto& region = event->second.second;
            if (shared && (region.empty() || !regions.insert(region).second)) return false;
            if (!pairs.emplace(id, region).second) return false;
        }
        if (accepted) return pairs.size() == dialed_expected_.size();
        for (const auto& [generation, id] : accepted_expected_) {
            const auto peer = pairs.find(id);
            if (peer == pairs.end() || peer->second != accepted_.at(generation).second) return false;
        }
        return true;
    }

    const bool observing_;
    mutable std::mutex mutex_;
    std::atomic<bool> failed_{false};
    Expected accepted_expected_, dialed_expected_;
    Generations accepted_, dialed_;
};

} // namespace celeritas::test
