// Domain: verification
// サービス 1 つ分の Node と、そこで見えたこと。名前は試験ごとに変え、同じ PC
// で並べて動かしてもぶつからないようにする。
#pragma once

#include "certificate.hpp"
#include "check.hpp"

#include <celeritas/node.hpp>
#include <portus/cbor.hpp>
#include <portus/socket.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace celeritas::test {

using portus::Json;

inline constexpr std::uint16_t kEcho = 0x7f01;
inline constexpr std::uint16_t kWork = 0x7f02;
inline constexpr ContractErrors kErrors{.version_unsupported = 0x7f01,
                                        .unauthenticated = 0x7f02,
                                        .busy = 0x7f03,
                                        .unavailable = 0x7f04};
inline const std::string kServiceSecret = "SECRET-service-credential";
inline const std::string kPersonSecret = "SECRET-person-proof";

/** 同じ code には、いつも同じ鍵。鍵と、同じ PC での名前は、CELERITAS_TEST_RUN
 * で決まるフォルダを通して子のプロセスと共有する。 */
const Identity& identity_of(const std::string& service);
std::string key_of(const std::string& service);
/** この実行だけの、同じ PC での名前。 */
std::string local_name_of(const std::string& service);

inline std::string cbor(const Json& value) { return portus::cbor_encode(value).bytes.value(); }

/** 来た順に 1 行ずつ残し、来るまで待つ。Thread-safety: thread-safe */
class Notes {
public:
    void add(std::string line);
    /** 来なければ "nothing"。 */
    std::string next(std::chrono::milliseconds wait = std::chrono::seconds(20));
    /** 頭がその文字列の行まで読み進める。 */
    std::string until(const std::string& start);
    bool quiet();

private:
    std::mutex mutex_;
    std::condition_variable changed_;
    std::deque<std::string> lines_;
};

/** Thread-safety: thread-compatible。accepts と handled と log_text だけは、動いている間も使える。
 */
struct Station {
    explicit Station(const std::string& service,
                     std::vector<std::string> known = {"alpha", "beta"});
    ~Station();
    Station(const Station&) = delete;
    Station& operator=(const Station&) = delete;

    void on(std::uint16_t number, std::function<void(Request&&, Reply)> handle,
            RunsOn runs_on = RunsOn::Worker);
    /** route の側だけで待ち受けて始める。 */
    void open(Route route);
    void close();
    /** 相手への口。相手が route で待ち受けているものとして居場所を書く。 */
    Peer to(const Station& other) const;
    Peer to(const std::string& service) const {
        return node->peer({.service = service, .local_name = {}, .url = {}});
    }
    std::string log_text();

    std::atomic<bool> accepts{true};
    std::atomic<int> handled{0};
    NodeOptions options;
    std::uint16_t port = 0;
    Route route = Route::Local;
    std::mutex mutex;
    std::string log;
    std::unique_ptr<Node> node; // 最初に壊す
};

/** TCP はつながるが、何も答えない相手。つなぐ途中で止まった様子を、どの OS でも同じに作る。 */
class SilentPeer {
public:
    SilentPeer();
    ~SilentPeer();
    SilentPeer(const SilentPeer&) = delete;
    SilentPeer& operator=(const SilentPeer&) = delete;
    Peer seen_from(Node& node) const;

private:
    portus::Listener listener_;
};

Outgoing outgoing(std::uint16_t operation, const Json& params = Json::object(),
                  std::string subject = {});
/** 結果を 1 行にする。 */
std::string line_of(const Answer& answer);
/** 起きたことを notes に書く Events。 */
Events told(Notes& notes, std::string name = {});

/** 条件が成り立つまで待つ。 */
bool eventually(const std::function<bool()>& condition,
                std::chrono::milliseconds wait = std::chrono::seconds(10));

/** 答えずに取っておいた Reply。Thread-safety: thread-safe */
class Kept {
public:
    void add(Reply reply) {
        const std::lock_guard lock(mutex_);
        replies_.push_back(std::move(reply));
    }
    /** count 個そろうのを待って、写しを返す。 */
    std::vector<Reply> wait(std::size_t count) {
        CHECK(eventually([&] {
            const std::lock_guard lock(mutex_);
            return replies_.size() >= count;
        }));
        const std::lock_guard lock(mutex_);
        return replies_;
    }

private:
    std::mutex mutex_;
    std::vector<Reply> replies_;
};

} // namespace celeritas::test
