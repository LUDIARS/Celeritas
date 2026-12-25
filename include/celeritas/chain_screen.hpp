// Domain: chain
// 画面 (browser、WebView、mobile) からチェーンを始め、続きを受ける口 (AIFormat
// protocol/chain-carriage.md)。 サービスから来た要求と同じ受付台帳・時計・保存・失効を使う。どれも
// ChainService から呼ぶ。
//
// 分担
//   サービスの HTTP の口: 待受、認証、Origin と CSRF の確かめ、path の振り分け、本文の大きさの上限
//   ここ: JSON の読み書き、受付、規定時間での pending、push、HTTP の状態コード
//
// 使い方は ChainService の start_from_screen、read_from_screen、cancel_from_screen、connect_screen
// にある。
#pragma once

#include <portus/chain_json.hpp>

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace celeritas {

/** 画面の呼び出し元の code。サービスがこの code を名乗っても受け付けない。 */
inline constexpr std::string_view kScreenService = "browser";

/** 契約の error を画面へ返すときの形。値は API の定義に書いたもの。 */
struct ScreenError {
    std::uint16_t code = 0; // Refusal::code
    int status = 0;         // HTTP の状態コード
    std::string name{};     // "SCENE_NOT_READY" など
};

/** HTTPS の要求 1 つへの答え。必ず一度だけ呼ばれる。画面がもう居なくても呼ばれる。 */
using ScreenAnswer = std::function<void(portus::ChainHttpAnswer&& answer)>;

/**
 * 画面の WebSocket への出口。どちらも ChainService の糸 1 本から順に呼ばれるので、待たない。
 * 送り溜まりの上限は WebSocket の側が持つ。超えて切れても、画面は読み直しで続きを受け取れる。
 */
struct ScreenSink {
    std::function<void(std::string message)> send{};
    /** 接続を切る。この後は send を呼ばない。reason は記録用で、相手が送った値を含まない。 */
    std::function<void(const std::string& reason)> close{};
};

namespace detail {
class ServiceCore;
} // namespace detail

/** 画面の WebSocket 1 本。無くなれば leave と同じ。ChainService より長く持ってよい。 */
// Thread-safety: receive と leave は、どの糸からでも呼べる
class ScreenConnection {
public:
    ScreenConnection() = default;
    ScreenConnection(std::weak_ptr<detail::ServiceCore> core, std::uint64_t number)
        : core_(std::move(core)), number_(number) {}
    ~ScreenConnection() { leave(); }
    ScreenConnection(const ScreenConnection&) = delete;
    ScreenConnection& operator=(const ScreenConnection&) = delete;
    ScreenConnection(ScreenConnection&& other) noexcept
        : core_(std::move(other.core_)), number_(other.number_) {}
    ScreenConnection& operator=(ScreenConnection&& other) noexcept;

    /**
     * 届いた text のメッセージを渡す。チェーンのものなら true (答えは sink に出る)。
     * false なら、相乗りしているほかの用途のもの。
     */
    bool receive(std::string_view message) const;
    /** 接続が切れた。仕事は続ける。入れ違いで、この後に sink が一度呼ばれることがある。 */
    void leave() noexcept;

private:
    std::weak_ptr<detail::ServiceCore> core_;
    std::uint64_t number_ = 0;
};

} // namespace celeritas
