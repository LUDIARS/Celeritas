// Domain: local-route
#include "pipe_route.hpp"

#include "../link/pause.hpp"

#include <utility>

namespace celeritas::detail {

PipeRoute::PipeRoute(Reactor& reactor, std::shared_ptr<Pipe> pipe, std::size_t max_buffered,
                     std::string initial_bytes)
    : reactor_(reactor),
      pipe_(std::move(pipe)),
      max_buffered_(max_buffered),
      initial_(std::move(initial_bytes)) {}

void PipeRoute::start(std::shared_ptr<RouteSink> sink) {
    sink_ = std::move(sink);
    pipe_->listen({.received =
                       [weak = weak_from_this()](std::string_view bytes) {
                           if (const auto self = weak.lock()) {
                               if (const auto current = self->sink_) current->on_bytes(bytes);
                           }
                       },
                   .writable =
                       [weak = weak_from_this()] {
                           if (const auto self = weak.lock()) self->flush();
                       },
                   .closed =
                       [weak = weak_from_this()] {
                           if (const auto self = weak.lock()) self->finish("接続が切れた");
                       }});
    if (const auto early = std::exchange(initial_, {}); !early.empty()) {
        if (const auto current = sink_) current->on_bytes(early);
    }
}

bool PipeRoute::write(std::string_view head, std::string_view body) {
    bool post_flush = false;
    bool too_much = false;
    {
        const auto lock = brief_lock(out_mutex_);
        if (shut_.load() || !leaving_.empty()) return false;
        pending_.append(head).append(body);
        const auto left = pending_.size() - pending_at_;
        buffered_.store(left, std::memory_order_relaxed);
        too_much = left > max_buffered_;
        if (!too_much && !flush_posted_) {
            flush_posted_ = true;
            post_flush = true;
        }
    }
    if (too_much) {
        shut("相手が読まない");
        return false;
    }
    if (post_flush) {
        reactor_.post([self = shared_from_this()] { self->flush(); });
    }
    return true;
}

void PipeRoute::flush() {
    if (!sink_) return;
    bool drained = false;
    bool failed = false;
    bool want_write = false;
    std::string leaving;
    {
        const auto lock = brief_lock(out_mutex_);
        flush_posted_ = false;
        while (pending_at_ < pending_.size()) {
            const auto chunk = std::string_view(pending_).substr(pending_at_);
            const auto result = pipe_->write_some(chunk);
            pending_at_ += result.written;
            if (result.failed) {
                failed = true;
                break;
            }
            if (result.would_block) {
                want_write = true;
                break;
            }
        }
        if (pending_at_ == pending_.size()) {
            pending_.clear();
            pending_at_ = 0;
            drained = true;
        } else if (pending_at_ > pending_.size() / 2) {
            pending_.erase(0, std::exchange(pending_at_, 0));
        }
        buffered_.store(pending_.size() - pending_at_, std::memory_order_relaxed);
        if (drained && !pipe_->unsent()) leaving = leaving_;
    }
    if (failed) return finish("相手が読まない");
    if (want_write != watching_write_) {
        watching_write_ = want_write;
        pipe_->watch_writable(want_write);
    }
    if (drained) {
        if (const auto sink = sink_) sink->on_drained();
    }
    if (!leaving.empty()) finish(leaving, true);
}

void PipeRoute::shut(const std::string& reason) {
    if (shut_.exchange(true)) return;
    reactor_.post([self = shared_from_this(), reason] { self->finish(reason); });
}

void PipeRoute::leave(const std::string& reason) {
    {
        const auto lock = brief_lock(out_mutex_);
        if (shut_.load() || !leaving_.empty()) return;
        leaving_ = reason;
    }
    reactor_.post([self = shared_from_this()] { self->flush(); });
}

void PipeRoute::finish(const std::string& reason, bool sent_all) {
    shut_.store(true);
    if (watching_write_) {
        watching_write_ = false;
        pipe_->watch_writable(false);
    }
    if (sent_all)
        pipe_->leave();
    else
        pipe_->close();
    if (const auto sink = std::exchange(sink_, nullptr)) sink->on_closed(reason);
}

} // namespace celeritas::detail
