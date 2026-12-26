// Domain: chain
// 自分のチェーンの中から、ほかのサービスのチェーンを呼ぶ。相手の行を自分の木へ写し、終わり方が封筒で分からないときも単位を終える。
#pragma once

#include <celeritas/chain_client.hpp>
#include <celeritas/chain_service.hpp>

#include <functional>
#include <optional>
#include <string>

namespace celeritas {

struct ChainRelay {
    std::string unit{};     // req を付けて足し、始めた単位
    ChainRequest request{}; // context は書かない。単位から決まる
    portus::ChainTree::RowFilter
        filter{}; // 自分の呼び出し元に見せない項目を落とす。必須 (portus::keep_chain_outline など)
    /** 写した後に、木を進める錠の中で呼ぶ。単位が終わっていれば、次の単位を足すか自分を終える。advance は呼ばない。 */
    std::function<void(portus::ChainTree& tree, std::int64_t now_ms)> after{};
};

/**
 * 相手を呼び始める。単位が呼び出しの単位でないか、filter が無ければ空。
 * 返した Id を単位と対応付けておき、ChainServiceOptions::stop でその単位が来たら client.cancel(id,
 * …) を呼ぶ。
 */
[[nodiscard]] std::optional<ChainClient::Id> relay_chain(const ChainService& service,
                                                         const portus::ChainKey& key,
                                                         ChainClient& client, ChainRelay relay);

} // namespace celeritas
