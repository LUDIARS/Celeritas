// Domain: verification
// 相手の居ない経路。送ったフレームと、頼まれた時間待ちを控える。時計は試験が進めるので、10
// 秒の期限も 待たずに確かめられる。 Thread-safety: write
// は、どの糸からでも呼べる。ほかは試験の糸だけが使う
#pragma once

#include "link/link.hpp"

#include <chrono>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace celeritas::test {

struct PaperRoute : detail::ByteRoute {
    explicit PaperRoute(Route given = Route::Local) : kind(given) {}

    void start(std::shared_ptr<detail::RouteSink> sink) override { to = std::move(sink); }
    bool write(std::string_view head, std::string_view body) override {
        const std::lock_guard lock(mutex);
        if (!closing.empty()) return false;
        written.append(head).append(body);
        return true;
    }
    void shut(const std::string& reason) override { note(reason, false); }
    void leave(const std::string& reason) override { note(reason, true); }
    [[nodiscard]] std::size_t buffered() const override { return 0; }
    void post(std::function<void()> task) override {
        const std::lock_guard lock(mutex);
        posted.push_back(std::move(task));
    }
    void after(std::chrono::milliseconds delay, std::function<void()> task) override {
        timers.emplace(clock + delay, std::move(task));
    }
    [[nodiscard]] Clock::time_point now() const override { return clock; }
    [[nodiscard]] Route route() const override { return kind; }

    /** 積まれた仕事を済ませ、閉じるように頼まれていたら閉じる。 */
    void settle() {
        for (;;) {
            std::unique_lock lock(mutex);
            if (posted.empty()) break;
            const auto task = std::move(posted.front());
            posted.pop_front();
            lock.unlock();
            task();
        }
        if (closing.empty()) return;
        if (const auto sink = std::exchange(to, nullptr)) sink->on_closed(closing);
    }
    void deliver(std::string_view bytes) {
        if (const auto sink = to) sink->on_bytes(bytes);
        settle();
    }
    /** 時計を進め、時刻の来たものを順に動かす。 */
    void pass(std::chrono::milliseconds time) {
        const auto until = clock + time;
        while (!timers.empty() && timers.begin()->first <= until) {
            clock = timers.begin()->first;
            const auto task = std::move(timers.begin()->second);
            timers.erase(timers.begin());
            task();
            settle();
        }
        clock = until;
    }
    /** 前に見てから送られたバイト列。 */
    std::string sent() {
        const std::lock_guard lock(mutex);
        return std::exchange(written, {});
    }
    /** 閉じる。試験の最後に、互いに持ち合う Link を離すのにも使う。 */
    void end() {
        shut("終わり");
        settle();
    }
    [[nodiscard]] std::string reason() const {
        const std::lock_guard lock(mutex);
        return closing;
    }
    /** 送り残しを渡してから閉じるように頼まれた。 */
    [[nodiscard]] bool left_gently() const {
        const std::lock_guard lock(mutex);
        return gentle;
    }

private:
    void note(const std::string& reason, bool gently) {
        const std::lock_guard lock(mutex);
        if (!closing.empty()) return;
        closing = reason;
        gentle = gently;
    }

    const Route kind;
    mutable std::mutex mutex;
    std::string written;
    std::deque<std::function<void()>> posted;
    std::string closing;
    bool gentle = false;
    std::shared_ptr<detail::RouteSink> to;
    std::multimap<Clock::time_point, std::function<void()>> timers;
    Clock::time_point clock = Clock::now();
};

/** 送られたバイト列を、フレームに分ける。 */
inline std::vector<portus::ServiceFrame> frames_of(std::string_view bytes) {
    portus::ServiceFrameReader reader(portus::kServiceFrameMaxWireBytes);
    reader.append(bytes);
    std::vector<portus::ServiceFrame> out;
    while (auto frame = reader.next()) out.push_back(std::move(*frame));
    return out;
}

} // namespace celeritas::test
