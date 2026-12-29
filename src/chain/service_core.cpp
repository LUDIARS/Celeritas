// Domain: chain
#include "service_core.hpp"

#include "../link/link.hpp"

#include <portus/cbor.hpp>
#include <portus/util.hpp>

#include <algorithm>
#include <utility>

namespace celeritas::detail {

using portus::ChainDestination;
using portus::ChainError;
using Kind = portus::ServiceFrameKind;

namespace {

constexpr std::int64_t kSaveRetryMs = 1000;
constexpr const char* kInterrupted = "interrupted";

Refusal refusal(ChainError error) {
    return {.code = static_cast<std::uint16_t>(error),
            .retryable = portus::chain_error_retryable(error),
            .message = portus::to_string(error),
            .diagnostics = {}};
}

portus::ChainPeer peer_of(const Request& request) {
    return {.service = request.caller.service,
            .subject = request.caller.subject.value_or(std::string())};
}

portus::ChainKey key_of(const Request& request, const std::string& chain, const std::string& call) {
    return {.service = request.caller.service, .chain = chain, .call = call};
}

} // namespace

ServiceCore::ServiceCore(ChainServiceOptions options)
    : options_(std::move(options)),
      subject_valid_(std::move(options_.host.subject_valid)),
      host_(host_options()) {}

portus::ChainHostOptions ServiceCore::host_options() {
    auto out = options_.host;
    // どちらの運び方でも一つに収まる大きさにする。CBOR で始めたチェーンを JSON
    // で読むことは無いが、上限は台帳に 1 つ
    out.max_body_bytes = std::min(options_.max_frame_length - detail::kLogicalBodyMargin,
                                  portus::kChainJsonMaxEnvelopeBytes);
    out.subject_valid = {};
    if (subject_valid_)
        out.subject_valid = [this](const std::string& subject) { return still_valid(subject); };
    return out;
}

void ServiceCore::run() {
    ticker_ = std::make_unique<Ticker>(options_.now_ms, [this] { return step(); });
}

void ServiceCore::stop() {
    std::call_once(stop_once_, [this] { finish(); });
}

void ServiceCore::finish() {
    ticker_->stop();
    Lock lock(mutex_);
    stopped_ = true;
    // ここから先は木が進まない。まだ書いていないものを、1 回ずつ書いて終える
    for (const auto& [key, at] : std::exchange(saves_, {})) {
        if (!write(key, lock)) log("celeritas: 止めるときに、チェーンを保存できなかった");
    }
    // Reply と source が互いに持ち合ったまま残らないように、送り先を放す
    slots_.clear();
    endings_.clear();
    held_.clear();
    desk_.shut();
    answer_screens(lock);
}

void ServiceCore::log(const std::string& message) const noexcept {
    try {
        if (options_.log) options_.log(message);
    } catch (...) {
        // 記録できないことを、チェーンの失敗にしない
        return;
    }
}

void ServiceCore::poke() const {
    if (ticker_) ticker_->poke();
}

//---- 失効 (錠の中)

/** 失効していたら、まだ送っていない行を捨てる。相手は、認証し直した ReadChain で受け取れる。 */
bool ServiceCore::still_valid(const std::string& subject) {
    const bool valid = subject_valid_(subject);
    if (!valid) discard(subject);
    return valid;
}

/** ChainHost の中から呼ばれることがあるので、ここでは host_ に触らず、後始末を settle と ticker
 * に任せる。 */
void ServiceCore::discard(const std::string& subject) {
    for (auto& [number, slot] : slots_) {
        if (slot.subject != subject || slot.revoked) continue;
        slot.revoked = true;
        slot.queue.clear();
        if (slot.closing)
            drop_later(number);
        else
            unblocked_.push_back(number);
    }
    for (const auto number : desk_.discard(subject)) drop_later(number);
}

//---- 送り出し (錠の中)

std::uint64_t ServiceCore::open_slot(const Reply& reply, const Request& request, Key chain) {
    slots_.emplace(++last_number_,
                   Slot(reply, request.caller.subject.value_or(std::string()), std::move(chain)));
    return last_number_;
}

void ServiceCore::close_slot(std::uint64_t number) {
    if (const auto found = slots_.find(number); found != slots_.end()) {
        const auto ending = endings_.find(found->second.chain);
        if (ending != endings_.end() && ending->second == number) endings_.erase(ending);
        slots_.erase(found);
    }
    host_.drop_connection(number);
}

/** 送るものが無くなるまで、台帳の出力を片付ける。 */
void ServiceCore::settle(Output& out) {
    while (!out.frames.empty() || !out.released.empty() || !out.check.empty() ||
           !out.save.empty() || !out.forget.empty() || !unblocked_.empty()) {
        auto batch = std::exchange(out, {});
        std::set<std::uint64_t> filled;
        for (const auto& frame : batch.frames) {
            if (frame.kind == Kind::push && !desk_.holds(frame.to.connection))
                filled.insert(frame.to.connection);
        }
        // 届け先が移った。元の番号で始めた続きを送り切ってから、移った先に答える。まだ始めていない
        // 行は、移った先の答えに入る
        for (const auto& to : batch.released) {
            const auto same = [&to](const auto& frame) { return frame.to == to; };
            if (std::ranges::none_of(batch.frames, same)) hand_off(to.connection);
        }
        for (auto& frame : batch.frames) {
            // 封筒が一つに収まらなければ、応答の後に残りが push で続く
            const bool ends = std::ranges::contains(batch.released, frame.to) &&
                              !filled.contains(frame.to.connection);
            deliver(frame, ends);
        }
        for (const auto& to : batch.released) finish_sending(to);
        for (const auto number : filled) {
            const auto found = slots_.find(number);
            if (found == slots_.end()) continue;
            // 取り出されるまで次を作らせず、その間の変化を最新の行にまとめる
            if (!found->second.closing) host_.set_writable(number, false, now(), out);
            found->second.reply.wake();
        }
        for (const auto& key : batch.check) note_stops(key);
        for (const auto& key : batch.save) saves_.try_emplace(key, now());
        forgets_.insert(forgets_.end(), batch.forget.begin(), batch.forget.end());
        for (const auto number : std::exchange(unblocked_, {}))
            host_.set_writable(number, true, now(), out);
    }
    if (!stops_.empty() || !saves_.empty() || !forgets_.empty() || desk_.has_calls()) poke();
}

void ServiceCore::deliver(portus::ChainOutgoing& frame, bool ends) {
    const auto number = frame.to.connection;
    if (desk_.holds(number)) return desk_.deliver(frame);
    const auto found = slots_.find(number);
    if (found == slots_.end()) return;
    Slot& slot = found->second;
    if (frame.kind == Kind::push) {
        slot.queue.push_back({.body = std::move(frame.body), .last = false});
        return;
    }
    if (frame.kind == Kind::error) {
        slot.reply.refuse(refusal(frame.error.value_or(ChainError::unavailable)));
        return close_slot(number);
    }
    replace_ending(slot.chain);
    if (ends) {
        slot.reply.finish(std::move(frame.body));
        return close_slot(number);
    }
    // 接続がもう無ければ、続きは、張り直した接続の ReadChain で受け取られる
    if (!slot.reply.pending(std::move(frame.body), source(number))) close_slot(number);
}

void ServiceCore::hand_off(std::uint64_t number) {
    const auto found = slots_.find(number);
    if (found == slots_.end()) return;
    found->second.reply.release();
    close_slot(number);
}

/** 終わったチェーンに、また答える。前の送り先へまだ送っていない終わりの続きは、この答えに入っている。
 * 答えの後に送ると、相手がもう使い終えた番号に届くので、送るのをやめる。 */
void ServiceCore::replace_ending(const Key& chain) {
    if (const auto found = endings_.find(chain); found != endings_.end()) hand_off(found->second);
}

void ServiceCore::finish_sending(const ChainDestination& to) {
    if (desk_.holds(to.connection)) return desk_.release(to);
    const auto found = slots_.find(to.connection);
    if (found == slots_.end()) return;
    Slot& slot = found->second;
    if (slot.queue.empty()) {
        slot.reply.release();
        return close_slot(to.connection);
    }
    slot.queue.back().last = true;
    slot.closing = true;
    endings_.insert_or_assign(slot.chain, to.connection);
}

PushSource ServiceCore::source(std::uint64_t number) {
    // 接続が切れても、送り終えても、source は壊される
    std::shared_ptr<void> guard(
        nullptr, [core = shared_from_this(), number](void*) { core->drop_later(number); });
    return [core = shared_from_this(), number, guard = std::move(guard)] {
        return core->next_push(number);
    };
}

std::optional<Push> ServiceCore::next_push(std::uint64_t number) {
    const std::lock_guard lock(mutex_);
    auto found = slots_.find(number);
    if (found == slots_.end()) return std::nullopt;
    Output out;
    // 積んでから取り出すまでの間の失効も、送る直前に確かめる
    if (const auto subject = found->second.subject;
        !subject.empty() && subject_valid_ && !found->second.revoked && !still_valid(subject)) {
        host_.revoke_subject(subject, now(), out);
        settle(out);
        found = slots_.find(number);
        if (found == slots_.end()) return std::nullopt;
    }
    Slot& slot = found->second;
    if (slot.queue.empty()) return std::nullopt;
    auto push = std::move(slot.queue.front());
    slot.queue.pop_front();
    // 最後の物も、実際に送るまでは、後から来た要求の答えに譲りうる。送り先は、送り終えてから消える
    if (!push.last && slot.queue.empty()) {
        host_.set_writable(number, true, now(), out);
        settle(out);
    }
    return push;
}

void ServiceCore::drop_later(std::uint64_t number) noexcept {
    try {
        {
            const std::lock_guard lock(dropped_mutex_);
            dropped_.push_back(number);
        }
        poke();
    } catch (...) {
        // 覚えられなくても、次に送るときに切断が分かる
        log("celeritas: 切断を記録できなかった");
    }
}

//---- 止める・書く (ticker の糸)

void ServiceCore::note_stops(const Key& key) {
    auto* tree = host_.tree(key);
    if (tree == nullptr) return;
    auto units = tree->take_stops();
    auto& all = stops_[key];
    all.insert(all.end(), units.begin(), units.end());
}

std::optional<std::int64_t> ServiceCore::step() noexcept {
    try {
        return work();
    } catch (...) {
        log("celeritas: チェーンの時計の仕事が例外で終わった");
        return now() + kSaveRetryMs;
    }
}

std::optional<std::int64_t> ServiceCore::work() {
    Lock lock(mutex_);
    Output out;
    for (const auto number : take_dropped()) close_slot(number);
    host_.poll(now(), out);
    check_screens(out);
    settle(out);
    answer_screens(lock);

    const auto stops = std::exchange(stops_, {});
    for (const auto& stop : stops) {
        if (!options_.stop || stop.second.empty()) continue;
        lock.unlock();
        tell("stop", [this, &stop] { options_.stop(stop.first, stop.second); });
        lock.lock();
    }
    for (const auto& key : std::exchange(forgets_, {})) {
        if (!options_.forget) continue;
        lock.unlock();
        tell("forget", [&] { options_.forget(key); });
        lock.lock();
    }
    write_due(lock);

    auto due = host_.next_due();
    for (const auto& [key, at] : saves_) due = std::min(at, due.value_or(at));
    if (screens_due_) due = std::min(*screens_due_, due.value_or(*screens_due_));
    if (!stops_.empty() || !forgets_.empty() || desk_.has_calls()) due = now();
    return due;
}

std::vector<std::uint64_t> ServiceCore::take_dropped() {
    const std::lock_guard lock(dropped_mutex_);
    return std::exchange(dropped_, {});
}

template <std::invocable Call>
void ServiceCore::tell(const char* name, Call call) const noexcept {
    try {
        call();
    } catch (...) {
        log("celeritas: " + std::string(name) + " が例外で終わった");
    }
}

/** 動いている間は ticker の糸だけから呼ぶので、画面には積んだ順に届く。 */
void ServiceCore::answer_screens(Lock& lock) {
    while (desk_.has_calls()) {
        const auto calls = desk_.take_calls();
        lock.unlock();
        for (const auto& call : calls) tell("画面への答え", call);
        lock.lock();
    }
}

void ServiceCore::write_due(Lock& lock) {
    std::vector<Key> ready;
    for (const auto& [key, at] : saves_) {
        if (at <= now()) ready.push_back(key);
    }
    for (const auto& key : ready) {
        saves_.erase(key);
        if (write(key, lock)) continue;
        log("celeritas: チェーンを保存できなかった。やり直す");
        saves_[key] = now() + kSaveRetryMs;
    }
}

/** 今の姿を 1 回書き、書けたら、それを待っていた答えを出す。 */
bool ServiceCore::write(const Key& key, Lock& lock) {
    const auto record = host_.record(key);
    auto answers = std::exchange(held_[key], {});
    held_.erase(key);
    if (!record) { // 保持が終わった。書く物はもう無い
        for (const auto& answer : answers) answer();
        return true;
    }
    bool written = false;
    writing_.insert(key);
    lock.unlock();
    tell("save", [&] { written = options_.save(*record); });
    lock.lock();
    writing_.erase(key);
    if (!written) {
        auto& waiting = held_[key];
        waiting.insert(waiting.begin(), std::make_move_iterator(answers.begin()),
                       std::make_move_iterator(answers.end()));
        return false;
    }
    for (const auto& answer : answers) answer();
    Output out;
    host_.saved(key, record->envelope.seq, now(), out);
    settle(out);
    answer_screens(lock);
    return true;
}

/** durable なら、受けたことを保存してから答える。answer は錠の中で呼ばれる。 */
void ServiceCore::after_saving(const Key& key, std::function<void()> answer) {
    if (!saves_.contains(key) && !writing_.contains(key)) return answer();
    saves_.try_emplace(key, now());
    held_[key].push_back(std::move(answer));
}

//---- 受付

ServiceCore::Checked ServiceCore::check(const ChainEntrance& entrance,
                                        const Request& request) const {
    if (!entrance.check) return {};
    try {
        return {.failed = false, .refused = entrance.check(request)};
    } catch (...) {
        // 例外の文には params が入りうるので出さない
        log("celeritas: チェーンの check が例外で終わった (操作 " +
            std::to_string(request.operation) + ")");
        return {.failed = true, .refused = std::nullopt};
    }
}

/** 錠の中。 */
portus::ChainAdmission ServiceCore::admit(const ChainEntrance& entrance, const Request& request,
                                          const portus::ChainContext& context,
                                          const ChainDestination& from, Output& out) {
    return host_.accept(peer_of(request), entrance.declaration, context,
                        portus::chain_request_digest(request.operation, request.contract_version,
                                                     request.params, entrance.not_compared),
                        from, now(), out);
}

/** 錠の外。 */
void ServiceCore::begin(const ChainEntrance& entrance, const Request& request,
                        const portus::ChainContext& context) {
    const Key key = key_of(request, context.chain, context.call);
    try {
        entrance.begin(key, request);
    } catch (...) {
        // 例外の文には params が入りうるので出さない
        log("celeritas: チェーンの begin が例外で終わった (操作 " +
            std::to_string(request.operation) + ")");
        abandon(key);
    }
}

/** 始められなかったチェーンを、期限まで待たせずに終える。 */
void ServiceCore::abandon(const Key& key) {
    advance(key, [&key](portus::ChainTree& tree, std::int64_t at) {
        // もう始まっていてもよい。終わっていれば何も変わらない
        (void)tree.start(key.call, at);
        (void)tree.fail(key.call, {.kind = kInterrupted, .retryable = false, .retry_after_ms = {}},
                        portus::UnitEffect::unknown, at);
    });
}

bool ServiceCore::advance(const Key& key, const Act& act) {
    {
        const std::lock_guard lock(mutex_);
        auto* tree = stopped_ ? nullptr : host_.tree(key);
        if (tree == nullptr) return false;
        act(*tree, now());
        Output out;
        host_.flush(key, now(), out);
        settle(out);
    }
    poke();
    return true;
}

//---- サービスからの要求

void ServiceCore::enter(const ChainEntrance& entrance, const Request& request, const Reply& reply) {
    const auto context = portus::parse_chain_context(request.params.at("ctx"));
    if (!context.value) {
        reply.refuse(refusal(ChainError::invalid_argument));
        return;
    }
    auto checked = check(entrance, request);
    if (checked.failed)
        checked.refused = Refusal{.code = entrance.errors.unavailable, .retryable = true};
    if (checked.refused) {
        reply.refuse(std::move(*checked.refused));
        return;
    }
    portus::ChainAdmission admission;
    {
        const std::lock_guard lock(mutex_);
        const auto number =
            open_slot(reply, request, key_of(request, context.value->chain, context.value->call));
        Output out;
        admission = admit(entrance, request, *context.value, {.connection = number}, out);
        if (admission.kind == portus::ChainAdmission::Kind::refused) {
            reply.refuse(refusal(admission.error));
            close_slot(number);
        }
        settle(out);
    }
    poke();
    if (admission.kind == portus::ChainAdmission::Kind::started)
        begin(entrance, request, *context.value);
}

void ServiceCore::read(const Request& request, const Reply& reply) {
    const auto parsed = portus::parse_read_chain(request.params);
    if (!parsed.value) {
        reply.refuse(refusal(ChainError::invalid_argument));
        return;
    }
    {
        const std::lock_guard lock(mutex_);
        const auto number =
            open_slot(reply, request, key_of(request, parsed.value->chain, parsed.value->call));
        Output out;
        if (const auto error =
                host_.read(peer_of(request), *parsed.value, {.connection = number}, now(), out)) {
            reply.refuse(refusal(*error));
            close_slot(number);
        }
        settle(out);
    }
    poke();
}

void ServiceCore::cancel(const Request& request, const Reply& reply) {
    const auto parsed = portus::parse_cancel_chain(request.params);
    if (!parsed.value) {
        reply.refuse(refusal(ChainError::invalid_argument));
        return;
    }
    {
        const std::lock_guard lock(mutex_);
        Output out;
        const auto result = host_.cancel(peer_of(request), *parsed.value, now(), out);
        settle(out);
        auto body =
            result.error ? std::nullopt : portus::cbor_encode(portus::to_json(result.reply)).bytes;
        if (!body) {
            reply.refuse(refusal(result.error.value_or(ChainError::unavailable)));
        } else {
            after_saving(key_of(request, parsed.value->chain, parsed.value->call),
                         [reply, body = std::move(*body)] { reply.finish(body); });
        }
    }
    poke();
}

//---- 木と失効

bool ServiceCore::restore(const portus::ChainRecord& record,
                          const portus::ChainOperation& declaration, portus::ChainRestore how) {
    bool usable = false;
    bool goes_on = false;
    {
        const std::lock_guard lock(mutex_);
        Output out;
        usable = host_.restore(record, declaration, now(), out, how);
        settle(out);
        const auto* tree = usable ? host_.tree(record.key) : nullptr;
        goes_on = tree != nullptr && !tree->finished();
    }
    if (goes_on) poke(); // 時計の糸は、期限がまだ無いと思って眠っている
    return usable;
}

bool ServiceCore::rebuild(const portus::ChainRecord& record,
                          const portus::ChainOperation& declaration, const Act& build) {
    {
        const std::lock_guard lock(mutex_);
        const auto at = now();
        Output out;
        const auto run = [&build, at](portus::ChainTree& tree) { build(tree, at); };
        if (!host_.rebuild(record, declaration, run, at, out)) return false;
        settle(out);
    }
    poke();
    return true;
}

std::optional<portus::ChainContext> ServiceCore::child_context(const Key& key,
                                                               const std::string& unit) {
    const std::lock_guard lock(mutex_);
    return host_.child_context(key, unit, now());
}

bool ServiceCore::has_work_for(const std::string& subject) {
    const std::lock_guard lock(mutex_);
    if (host_.has_work_for(subject)) return true;
    // 台帳が渡し終えた行も、送る直前に証明を確かめる。それまで見張りをやめさせない
    return std::ranges::any_of(slots_, [&subject](const auto& item) {
        const Slot& slot = item.second;
        return slot.subject == subject && !slot.revoked && !slot.queue.empty();
    });
}

void ServiceCore::revoke_subject(const std::string& subject) {
    {
        const std::lock_guard lock(mutex_);
        discard(subject);
        Output out;
        host_.revoke_subject(subject, now(), out);
        settle(out);
    }
    poke();
}

void ServiceCore::revoke_all_subjects() {
    {
        const std::lock_guard lock(mutex_);
        auto subjects = desk_.subjects();
        for (const auto& [number, slot] : slots_) {
            if (!slot.subject.empty()) subjects.insert(slot.subject);
        }
        for (const auto& subject : subjects) discard(subject);
        Output out;
        host_.revoke_all_subjects(now(), out);
        settle(out);
    }
    poke();
}

} // namespace celeritas::detail
