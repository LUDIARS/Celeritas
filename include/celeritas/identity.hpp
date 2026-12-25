// Domain: connection
// 接続の両端が使う、身元と相手の確かめ方。どの経路でも同じものを使う。
//   - 相手は TLS 1.3 の相互認証で確かめる。同じ PC の中でも省かない。検証を無効にする設定は無い
//   - 相手をどの鍵で認めるかは PeerCheck として外から渡す。空の PeerCheck では始められない
#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>

namespace celeritas {

/** 自分の証明書と秘密鍵 (PEM)。秘匿値。値はログにも失敗の理由にも出さない。 */
struct Identity {
    std::string certificate_pem{};
    std::string private_key_pem{};
};

/** 相手が示した鍵。その秘密鍵を持つことと、証明書が有効期間の内であることは TLS の側が確かめる。 */
struct PeerKey {
    std::string sha256{}; // 公開鍵 (SubjectPublicKeyInfo) の SHA-256。小文字の hex
};

/**
 * 相手を認めるならサービスの code、認めないなら空を返す。例外は「認めない」と扱う。
 * 相手を確かめる間は I/O の糸から、recheck_peers では呼んだ糸から呼ばれる。待つ処理をしない。
 */
using PeerCheck = std::function<std::optional<std::string>(const PeerKey& key)>;

/** 経路。呼ぶ側のコードは、どちらかを気にしなくてよい。 */
enum class Route : std::uint8_t {
    Local,  // 同じ PC。共有メモリの輪
    Remote, // 別の PC。TLS の上の WebSocket
};
[[nodiscard]] std::string_view to_string(Route route);

/** 証明書 (PEM) の公開鍵の SHA-256 (小文字の hex)。読めなければ空。鍵の登録に使う。 */
[[nodiscard]] std::optional<std::string> public_key_sha256(const std::string& certificate_pem);

} // namespace celeritas
