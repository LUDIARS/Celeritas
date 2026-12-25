// Domain: session
#include <celeritas/node.hpp>
#include <portus/tls_mutual.hpp>

namespace celeritas {

std::string_view to_string(SetupError error) {
    switch (error) {
        case SetupError::None: return "none";
        case SetupError::Service: return "service";
        case SetupError::PeerCheck: return "peer_check";
        case SetupError::Identity: return "identity";
        case SetupError::Limits: return "limits";
        case SetupError::Operations: return "operations";
        case SetupError::Verifier: return "verifier";
        case SetupError::Local: return "local";
        case SetupError::Remote: return "remote";
    }
    return "unknown";
}

std::string_view to_string(Lost lost) {
    switch (lost) {
        case Lost::NotSent: return "not_sent";
        case Lost::NoAnswer: return "no_answer";
        case Lost::Interrupted: return "interrupted";
    }
    return "unknown";
}

std::optional<std::string> public_key_sha256(const std::string& certificate_pem) {
    return portus::tls_key_sha256(certificate_pem);
}

} // namespace celeritas
