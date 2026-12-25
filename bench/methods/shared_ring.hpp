// Domain: verification
#pragma once
// 共有メモリの輪と、眠った相手を起こす仕組み (Bell) の組。spin_us の間は眠らずに輪を見る
//   眠る側: 印を立てる → 輪をもう一度見る → 眠る。書く側: 書く → 印を見る →
//   起こす。両方の間に全順序の柵を置く
#include "endpoint.hpp"
#include "ring.hpp"

#include <algorithm>
#include <concepts>
#include <memory>
#include <vector>

namespace bench {

struct Bell {
    Bell() = default;
    virtual ~Bell() = default;
    Bell(const Bell&) = delete;
    Bell& operator=(const Bell&) = delete;
    virtual void ring(std::size_t channel) = 0;
    virtual void sleep() = 0; // 誰かが鳴らすか、どれかが切れるまで
    virtual bool closed(std::size_t channel) const = 0;
    virtual bool detects_death() const = 0;
};

class SharedRingEndpoint final : public Endpoint {
public:
    SharedRingEndpoint(std::vector<Segment*> segments, std::unique_ptr<Bell> bell, bool server,
                       int spin_us)
        : bell_(std::move(bell)), spin_us_(spin_us) {
        for (Segment* segment : segments) {
            in_.push_back(server ? &segment->to_server : &segment->to_client);
            out_.push_back(server ? &segment->to_client : &segment->to_server);
        }
    }

    void send(std::size_t channel, const char* data, std::size_t size) override {
        Ring& ring = *out_[channel];
        while (size > 0) {
            const std::size_t count = ring.put(data, size);
            data += count;
            size -= count;
            if (count > 0) {
                std::atomic_thread_fence(std::memory_order_seq_cst);
                if (ring.reader_sleeps.load(std::memory_order_relaxed) != 0 &&
                    ring.reader_sleeps.exchange(0) != 0)
                    bell_->ring(channel);
                continue;
            }
            sleep_until(
                [&] { return !ring.full(); },
                [&](std::uint32_t on) { ring.writer_sleeps.store(on, std::memory_order_relaxed); },
                channel);
        }
    }

    std::size_t receive(std::size_t channel, char* out, std::size_t capacity) override {
        Ring& ring = *in_[channel];
        const std::size_t count = ring.take(out, capacity);
        if (count > 0) {
            std::atomic_thread_fence(std::memory_order_seq_cst);
            if (ring.writer_sleeps.load(std::memory_order_relaxed) != 0 &&
                ring.writer_sleeps.exchange(0) != 0)
                bell_->ring(channel);
        }
        return count;
    }

    void wait(std::vector<std::size_t>& ready) override {
        ready.clear();
        sleep_until([&] { return collect(ready); },
                    [&](std::uint32_t on) {
                        for (Ring* ring : in_)
                            ring->reader_sleeps.store(on, std::memory_order_relaxed);
                    },
                    in_.size());
    }
    bool closed(std::size_t channel) const override { return bell_->closed(channel); }
    bool detects_death() const override { return bell_->detects_death(); }

private:
    bool collect(std::vector<std::size_t>& ready) const {
        for (std::size_t i = 0; i < in_.size(); ++i) {
            if (!in_[i]->empty() || bell_->closed(i)) ready.push_back(i);
        }
        return !ready.empty();
    }

    template <typename Ready, typename Mark>
        requires std::invocable<Ready&> && std::invocable<Mark&, std::uint32_t>
    void sleep_until(Ready ready, Mark mark, std::size_t channel) {
        if (spin_us_ > 0) {
            const auto until = Clock::now() + std::chrono::microseconds(spin_us_);
            do {
                for (int i = 0; i < 32; ++i) {
                    if (ready()) return;
                    relax();
                }
            } while (Clock::now() < until);
        }
        for (;;) {
            mark(1);
            std::atomic_thread_fence(std::memory_order_seq_cst);
            if (ready() || (channel < in_.size() && bell_->closed(channel))) break;
            bell_->sleep();
        }
        mark(0);
    }

    std::vector<Ring*> in_;
    std::vector<Ring*> out_;
    std::unique_ptr<Bell> bell_;
    int spin_us_;
};

} // namespace bench
