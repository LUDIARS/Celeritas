// Domain: verification
// 往復の中の仕事を、項目ごとに 1 つの糸で測る。糸の受け渡しと眠りは含まない。
#include "link/link.hpp"
#include "local/ring.hpp"

#include <portus/cbor.hpp>
#include <portus/service_frame.hpp>

#include <chrono>
#include <cstdio>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

using namespace celeritas::detail;
using portus::Json;

namespace {

std::size_t kept = 0; // 結果を捨てさせない

void measure(const char* name, std::size_t bytes, int rounds,
             const std::function<std::size_t()>& act) {
    const auto from = std::chrono::steady_clock::now();
    for (int n = 0; n < rounds; ++n) kept += act();
    const std::chrono::duration<double, std::micro> took = std::chrono::steady_clock::now() - from;
    std::printf("%s,%zu,%.3f\n", name, bytes, took.count() / rounds);
}

} // namespace

int main() {
    std::puts("step,bytes,us");
    for (const std::size_t bytes : {std::size_t{16}, std::size_t{16384}, std::size_t{262144}}) {
        const int rounds = bytes > 100000 ? 200 : bytes > 1000 ? 2000 : 100000;
        const auto value = Json::object({{"text", std::string(bytes, 'x')}});
        const auto params = portus::cbor_encode(value).bytes.value();
        const auto body = portus::encode_service_request({.operation = 1,
                                                          .contract_version = 1,
                                                          .service_auth = "credential",
                                                          .subject_auth = {},
                                                          .params = params})
                              .value();
        const auto frames =
            portus::encode_service_message(portus::ServiceFrameKind::request, 1, body, true)
                .value();
        std::string wire;
        for (const auto& part : frames) wire.append(part);
        const portus::CborLimits limits{.max_bytes = std::size_t{1024} * 1024};
        measure("copy", bytes, rounds, [&] { return std::string(params).size(); });
        measure("json-build", bytes, rounds, [&] {
            return Json::object({{"text", std::string(bytes, 'x')}}).is_object() ? 1U : 0U;
        });
        measure("cbor-encode", bytes, rounds,
                [&] { return portus::cbor_encode(value).bytes->size(); });
        measure("cbor-decode", bytes, rounds,
                [&] { return portus::cbor_decode(params, limits).value ? 1U : 0U; });
        measure("request-encode", bytes, rounds, [&] {
            return portus::encode_service_request({.operation = 1,
                                                   .contract_version = 1,
                                                   .service_auth = "credential",
                                                   .subject_auth = {},
                                                   .params = params})
                ->size();
        });
        measure("request-decode", bytes, rounds,
                [&] { return portus::decode_service_request(body)->params.size(); });
        portus::ServiceFrameReader reader;
        portus::ServiceFrameReassembler reassembler;
        measure("frame-read", bytes, rounds, [&] {
            reader.append(wire);
            std::size_t got = 0;
            while (auto phys = reader.next()) {
                if (auto logical = reassembler.push(std::move(*phys))) got = logical->body.size();
            }
            return got;
        });
        const std::string& frame = wire;
        std::vector<std::byte> memory(std::size_t{1024} * 1024);
        const auto control = std::make_unique<RingControl>();
        RingWriter writer(*control, memory);
        RingReader taker(*control, memory);
        measure("ring", bytes, rounds, [&] {
            std::size_t size = writer.put(frame);
            for (auto part = taker.peek(); !part.empty(); part = taker.peek())
                taker.advance(part.size());
            return size;
        });
    }
    return kept == 0 ? 1 : 0;
}
