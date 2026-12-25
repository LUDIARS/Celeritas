// Domain: verification
// 方式ごとに相手のプロセスを起動し、往復・間を空けた往復・大きいデータ・多数の接続・落ちたときの検出を測る
//  結果は 1 行 1 値の CSV (方式,項目,値,単位) で標準出力へ
#include "endpoint.hpp"
#include "process.hpp"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>

namespace bench {
namespace {

enum class Command : std::uint32_t { echo = 1, sink = 2, cpu = 3, stop = 4 };

struct Header {
    std::uint32_t command = 0;
    std::uint32_t size = 0; // 続く本文
};

void receive_exact(Endpoint& endpoint, std::size_t channel, char* out, std::size_t size,
                   std::vector<std::size_t>& ready) {
    while (size > 0) {
        const std::size_t count = endpoint.receive(channel, out, size);
        out += count;
        size -= count;
        if (count > 0) continue;
        if (endpoint.closed(channel)) fail("相手が切れた");
        endpoint.wait(ready);
    }
}

const char* bytes_of(const double& value) {
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
    return reinterpret_cast<const char*>(&value);
}

// 相手側。どの接続に来た要求も、来た順に答える
void serve(Endpoint& endpoint, std::size_t channels) {
    struct Partial {
        std::string bytes;
    };
    std::vector<Partial> partial(channels);
    std::vector<std::size_t> ready;
    std::vector<char> chunk(1024 * 1024);
    std::size_t sunk = 0;
    for (;;) {
        endpoint.wait(ready);
        for (const std::size_t channel : ready) {
            std::string& bytes = partial[channel].bytes;
            for (;;) {
                const std::size_t count = endpoint.receive(channel, chunk.data(), chunk.size());
                if (count == 0) break;
                bytes.append(chunk.data(), count);
                for (;;) {
                    Header header;
                    if (bytes.size() < sizeof(header)) break;
                    std::memcpy(&header, bytes.data(), sizeof(header));
                    const std::size_t total = sizeof(header) + header.size;
                    if (bytes.size() < total) break;
                    switch (static_cast<Command>(header.command)) {
                        case Command::echo: endpoint.send(channel, bytes.data(), total); break;
                        case Command::sink: sunk += header.size; break;
                        case Command::cpu: {
                            const double cpu = process_cpu_ms();
                            endpoint.send(channel, bytes_of(cpu), sizeof(cpu));
                            break;
                        }
                        case Command::stop: return;
                    }
                    bytes.erase(0, total);
                }
            }
            if (endpoint.closed(channel)) return;
        }
    }
}

struct Timing {
    double p50;
    double p99;
    double p999;
};

Timing summarize(std::vector<double>& samples) {
    std::sort(samples.begin(), samples.end());
    const auto at = [&](double q) {
        return samples[std::min(samples.size() - 1,
                                static_cast<std::size_t>(q * static_cast<double>(samples.size())))];
    };
    return {at(0.50), at(0.99), at(0.999)};
}

double us_since(Clock::time_point from) {
    return std::chrono::duration<double, std::micro>(Clock::now() - from).count();
}

void report(const std::string& method, const std::string& item, double value, const char* unit) {
    std::printf("%s,%s,%.3f,%s\n", method.c_str(), item.c_str(), value, unit);
    std::fflush(stdout);
}

class Session {
public:
    Session(std::string method, std::size_t channels)
        : method_(std::move(method)),
          name_("celbench-" + std::to_string(process_number()) + "-" + std::to_string(++serial_)),
          channels_(channels),
          child_({"--peer", method_, name_, std::to_string(channels)}),
          endpoint_(open_endpoint({method_, name_, channels, false})) {}
    ~Session() {
        if (!alive_) return;
        const Header stop{static_cast<std::uint32_t>(Command::stop), 0};
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
        endpoint_->send(0, reinterpret_cast<const char*>(&stop), sizeof(stop));
    }
    Session(const Session&) = delete;
    Session& operator=(const Session&) = delete;

    void send(std::size_t channel, Command command, std::size_t size) {
        buffer_.resize(sizeof(Header) + size);
        const Header header{static_cast<std::uint32_t>(command), static_cast<std::uint32_t>(size)};
        std::memcpy(buffer_.data(), &header, sizeof(header));
        endpoint_->send(channel, buffer_.data(), buffer_.size());
    }
    void receive(std::size_t channel, std::size_t size) {
        buffer_.resize(size);
        receive_exact(*endpoint_, channel, buffer_.data(), size, ready_);
    }
    double round_trip(std::size_t size) {
        const auto start = Clock::now();
        send(0, Command::echo, size);
        receive(0, sizeof(Header) + size);
        return us_since(start);
    }
    double both_cpu_ms() {
        send(0, Command::cpu, 0);
        receive(0, sizeof(double));
        double theirs = 0;
        std::memcpy(&theirs, buffer_.data(), sizeof(theirs));
        return theirs + process_cpu_ms();
    }
    double kill_and_wait() {
        alive_ = false;
        const auto start = Clock::now();
        child_.kill();
        while (!endpoint_->closed(0)) {
            endpoint_->wait(ready_);
            char drain[64];
            (void)endpoint_->receive(0, drain, sizeof(drain));
        }
        return us_since(start);
    }
    Endpoint& endpoint() { return *endpoint_; }
    const std::string& method() const { return method_; }
    std::size_t channels() const { return channels_; }

private:
    static inline int serial_ = 0;
    std::string method_;
    std::string name_;
    std::size_t channels_;
    Child child_; // endpoint_ を先に閉じてから待つ
    std::unique_ptr<Endpoint> endpoint_;
    std::vector<char> buffer_;
    std::vector<std::size_t> ready_;
    bool alive_ = true;
};

void measure_round_trips(Session& session, double scale) {
    struct Case {
        std::size_t size;
        int count;
    };
    for (const Case& one :
         {Case{64, 20000}, Case{1024, 20000}, Case{16384, 8000}, Case{262144, 1000}}) {
        const int count = std::max(100, static_cast<int>(one.count * scale));
        for (int i = 0; i < count / 10; ++i) (void)session.round_trip(one.size);
        std::vector<double> samples;
        for (int i = 0; i < count; ++i) samples.push_back(session.round_trip(one.size));
        const Timing timing = summarize(samples);
        const std::string label = "rtt-" + std::to_string(one.size);
        report(session.method(), label + "-p50", timing.p50, "us");
        report(session.method(), label + "-p99", timing.p99, "us");
        report(session.method(), label + "-p999", timing.p999, "us");
    }
}

// 1 往復ごとに間を空ける。相手はいつも眠っているので、起こす時間が出る
void measure_paced(Session& session, double scale) {
    const int count = std::max(50, static_cast<int>(1500 * scale));
    std::vector<double> samples;
    const double before = session.both_cpu_ms();
    for (int i = 0; i < count; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        samples.push_back(session.round_trip(256));
    }
    const double cpu = session.both_cpu_ms() - before;
    const Timing timing = summarize(samples);
    report(session.method(), "paced-256-p50", timing.p50, "us");
    report(session.method(), "paced-256-p99", timing.p99, "us");
    report(session.method(), "paced-cpu-per-request", cpu * 1000.0 / count, "us");
}

void measure_bulk(Session& session, double scale) {
    constexpr std::size_t kPiece = 1024 * 1024;
    const int count = std::max(16, static_cast<int>(1024 * scale));
    (void)session.round_trip(8);
    const auto start = Clock::now();
    for (int i = 0; i < count; ++i) session.send(0, Command::sink, kPiece);
    (void)session.round_trip(8);
    report(session.method(), "bulk-1MiB", static_cast<double>(count) * 1048576.0 / us_since(start),
           "MB/s");
}

void measure_idle(Session& session) {
    const double before = session.both_cpu_ms();
    sleep_ms(1000);
    report(session.method(), "idle-cpu-" + std::to_string(session.channels()),
           session.both_cpu_ms() - before, "ms/s");
}

void measure_many(Session& session, double scale) {
    const int rounds = std::max(20, static_cast<int>(300 * scale));
    constexpr std::size_t kSize = sizeof(Header) + 64;
    std::vector<std::size_t> left(session.channels());
    std::vector<std::size_t> ready;
    std::vector<char> buffer(64 * 1024);
    std::vector<double> samples;
    for (int round = 0; round < rounds; ++round) {
        const auto start = Clock::now();
        for (std::size_t i = 0; i < session.channels(); ++i) {
            session.send(i, Command::echo, 64);
            left[i] = kSize;
        }
        std::size_t waiting = session.channels();
        while (waiting > 0) {
            session.endpoint().wait(ready);
            for (const std::size_t i : ready) {
                const std::size_t count =
                    session.endpoint().receive(i, buffer.data(), buffer.size());
                left[i] -= count;
                if (count > 0 && left[i] == 0) --waiting;
            }
        }
        samples.push_back(us_since(start) / static_cast<double>(session.channels()));
    }
    const Timing timing = summarize(samples);
    report(session.method(), "many-" + std::to_string(session.channels()) + "-per-request-p50",
           timing.p50, "us");
    report(session.method(), "many-" + std::to_string(session.channels()) + "-per-request-p99",
           timing.p99, "us");
}

void measure_death(const std::string& method) {
    std::vector<double> samples;
    for (int i = 0; i < 5; ++i) {
        Session session(method, 1);
        (void)session.round_trip(64);
        if (!session.endpoint().detects_death()) {
            report(method, "death", -1, "undetected");
            return;
        }
        samples.push_back(session.kill_and_wait());
    }
    report(method, "death-p50", summarize(samples).p50, "us");
}

void measure(const std::string& method, double scale) {
    {
        Session session(method, 1);
        measure_round_trips(session, scale);
        measure_paced(session, scale);
        measure_bulk(session, scale);
        measure_idle(session);
    }
    {
        Session session(method, 100);
        measure_many(session, scale);
        measure_idle(session);
    }
    measure_death(method);
}

} // namespace
} // namespace bench

int main(int argc, char** argv) {
    const std::vector<std::string> arguments(argv + 1, argv + argc);
    if (arguments.size() == 4 && arguments[0] == "--peer") {
        const std::size_t channels = std::strtoul(arguments[3].c_str(), nullptr, 10);
        const auto endpoint = bench::open_endpoint({arguments[1], arguments[2], channels, true});
        bench::serve(*endpoint, channels);
        return 0;
    }
    const double scale = arguments.empty() ? 1.0 : std::strtod(arguments[0].c_str(), nullptr);
    std::printf("method,item,value,unit\n");
    const std::vector<std::string> methods =
        arguments.size() > 1 ? std::vector<std::string>(arguments.begin() + 1, arguments.end())
                             : bench::method_names();
    for (const std::string& method : methods) bench::measure(method, scale);
    return 0;
}
