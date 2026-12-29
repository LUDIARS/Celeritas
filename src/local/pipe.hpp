// Domain: local-route
// 同じ PC のプロセスとの管と、それを 1 本の糸で待つ仕組み (内部)。Linux では AF_UNIX、Windows
// では名前付きパイプ。既定の IPC 経路では認証後にフレームをそのまま運び、共有メモリ opt-in 時は
// 確かめと起床・切断検出に使う。
//
// OS による確かめ:
// 待ち受けには、自分と同じ利用者だけがつなげる。つないだ後にも、相手のプロセスの利用者が自分と同じかを、
// 両側で確かめる。同じ利用者の別のプロセスは、これだけでは見分けられないので、この上で TLS
// の相互認証を行う。
//
// Thread-safety: Pipe::ring_bell と Poller::wake はどの糸からでも呼べる。ほかは I/O
// の糸だけが呼ぶ。
#pragma once

#include "region.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace celeritas::detail {

struct PipeEvents {
    std::function<void(std::string_view bytes)> received{};
    std::function<void()> writable{}; // write_some が詰まった後、再び書けるようになった
    std::function<void()> closed{};   // 相手が閉じたか落ちた。一度だけ。close を呼んだ後は来ない
};

struct PipeWriteResult {
    std::size_t written = 0;
    bool would_block = false;
    bool failed = false;
};

class Pipe {
public:
    Pipe() = default;
    virtual ~Pipe() = default;
    Pipe(const Pipe&) = delete;
    Pipe& operator=(const Pipe&) = delete;

    /** 呼ぶまで、何も受け取らない。呼び直すと差し替わる。 */
    virtual void listen(PipeEvents events) = 0;
    /** 確かめるやり取り (合計で数 KiB) を送る。待たずに送り切れなければ false。 */
    [[nodiscard]] virtual bool write(std::string_view bytes) = 0;
    /** 待たずに入る分だけ送る (IPC 経路のストリーミング送信用)。I/O の糸から呼ぶ。 */
    [[nodiscard]] virtual PipeWriteResult write_some(std::string_view bytes) = 0;
    /** 書き込み可能通知の有効・無効を切り替える。I/O の糸から呼ぶ。 */
    virtual void watch_writable(bool enabled) = 0;
    /** 1 バイトを送る。送れなくても待たない (前の 1
     * バイトがまだ届いていないだけなので、相手は起きる)。 */
    virtual void ring_bell() noexcept = 0;
    /** すぐに閉じる。相手がまだ読んでいない分は、失われることがある。 */
    virtual void close() = 0;
    /** write_some で受け取った分のうち、まだ相手へ渡していないものがあるか。無くなれば writable
     * が来る。 */
    [[nodiscard]] virtual bool unsent() const = 0;
    /** 渡した分を相手が読めるまま残して閉じる。unsent が無くなってから呼ぶ。 */
    virtual void leave() = 0;

    /** 共有メモリを相手に渡す準備をする。戻り値を、次の write で相手へ伝える。 */
    [[nodiscard]] virtual std::optional<std::uint64_t> hand_over(const SharedRegion& region) = 0;
    /** 相手が hand_over した共有メモリを受け取る。 */
    [[nodiscard]] virtual std::optional<SharedRegion> take_over(std::uint64_t token,
                                                                std::size_t size) = 0;
};

enum class DialFailure : std::uint8_t {
    None,
    Absent,   // 待ち受けが無い
    Stranger, // 待ち受けているのが、ほかの利用者
    Failed,   // そのほか
};

class Poller {
public:
    [[nodiscard]] static std::unique_ptr<Poller> create();
    Poller() = default;
    virtual ~Poller() = default;
    Poller(const Poller&) = delete;
    Poller& operator=(const Poller&) = delete;

    /** 名前で待ち受ける。使用中か、作れなければ false。 */
    [[nodiscard]] virtual bool listen(const std::string& name,
                                      std::function<void(std::shared_ptr<Pipe>)> accepted) = 0;
    virtual void stop_listening() = 0;
    /** 閉じた管の後始末を済ませる。戻った後は、待ち受けていた名前を次の Node が使える。管を全部
     * 閉じてから、最後に一度だけ呼ぶ。 */
    virtual void settle() = 0;
    struct Dialed {
        std::shared_ptr<Pipe> pipe{};
        DialFailure failure = DialFailure::None;
    };
    /** 待たずにつなぐ。 */
    [[nodiscard]] virtual Dialed dial(const std::string& name) = 0;

    /** 何か起きるか、時間がたつか、wake されるまで待って、起きたことを知らせる。空なら無期限。 */
    virtual void wait(std::optional<std::chrono::milliseconds> timeout) = 0;
    virtual void wake() noexcept = 0;
};

} // namespace celeritas::detail
