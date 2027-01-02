// Domain: verification
#pragma once

#include <celeritas/operation.hpp>

#include <atomic>
#include <memory>
#include <string_view>

namespace celeritas::detail {

enum class ObservedTransport { pipe, ring, unknown };

struct ConnectionObserver {
    virtual ~ConnectionObserver() = default;
    virtual void negotiated(bool accepted, std::shared_ptr<const ConnectionState> generation,
                            std::string_view connection_id) noexcept = 0;
    virtual void opened(bool accepted, std::shared_ptr<const ConnectionState> generation,
                        ObservedTransport transport, std::string_view region_nonce) noexcept = 0;
};

inline std::atomic<ConnectionObserver*> connection_observer{nullptr};

} // namespace celeritas::detail
