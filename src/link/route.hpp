// Domain: connection
// 経路 1 本の口 (内部)。バイト列を順に運ぶことと、切れたことを知らせることだけを受け持つ。
//
// Thread-safety: write・shut・leave・buffered・post はどの糸からでも呼べる。RouteSink
// は、その経路の I/O の糸から重ならずに呼ぶ。 write・shut・leave の中から RouteSink を呼ばない
// (呼ぶ側が錠を持っているため)。
#pragma once

#include <celeritas/identity.hpp>

#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace celeritas::detail {

class RouteSink {
public:
    RouteSink() = default;
    virtual ~RouteSink() = default;
    RouteSink(const RouteSink&) = delete;
    RouteSink& operator=(const RouteSink&) = delete;

    virtual void on_bytes(std::string_view bytes) = 0;
    virtual void on_drained() = 0; // 溜まっていた送信待ちがはけた
    /** 一度だけ、最後に呼ぶ。reason は表示用で、相手が送った値を入れない。 */
    virtual void on_closed(const std::string& reason) = 0;
};

using WritePermit = std::function<bool()>;

class ByteRoute {
public:
    using Clock = std::chrono::steady_clock;

    ByteRoute() = default;
    virtual ~ByteRoute() = default;
    ByteRoute(const ByteRoute&) = delete;
    ByteRoute& operator=(const ByteRoute&) = delete;

    /** 受け取りを始める。I/O の糸から、最初に一度だけ呼ぶ。 */
    virtual void start(std::shared_ptr<RouteSink> sink) = 0;
    /** head と body を続けて送る。閉じているなら false。 */
    virtual bool write(std::string_view head, std::string_view body) = 0;
    // Local transports commit at admission into their byte stream. WSS
    // overrides this to carry the decision to the asynchronous TLS writer.
    virtual bool write_guarded(std::string_view frame, const WritePermit& permit) {
        if (permit()) return write(frame, {});
        shut("authorization ended");
        return false;
    }
    /** すぐに切る。まだ渡せていない分は捨ててよい。 */
    virtual void shut(const std::string& reason) = 0;
    /** この後の write を断り、今までに受け取った分を相手へ渡し終えてから閉じる。待つ間の shut は、
     * 待たずに切る。 */
    virtual void leave(const std::string& reason) = 0;
    /** 相手へまだ渡せていない量。 */
    [[nodiscard]] virtual std::size_t buffered() const = 0;
    /** I/O の糸で task を動かす。止まっていれば動かさない。 */
    virtual void post(std::function<void()> task) = 0;
    /** I/O の糸で、時間がたったら task を動かす。取り消しは無いので、task
     * が要るかどうかを自分で見る。 */
    virtual void after(std::chrono::milliseconds delay, std::function<void()> task) = 0;
    /** after が使う時計。試験は、待たずに進める。 */
    [[nodiscard]] virtual Clock::time_point now() const { return Clock::now(); }
    [[nodiscard]] virtual Route route() const = 0;
};

} // namespace celeritas::detail
