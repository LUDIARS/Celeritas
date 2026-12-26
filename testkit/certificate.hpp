// Domain: verification
#pragma once
// テスト専用の証明書。毎回作る使い捨て
#include <string>

namespace celeritas::test {

struct Pem {
    std::string certificate;
    std::string private_key;
};

// 自己署名 (P-256)。有効期間は今からの秒で指定する
Pem make_self_signed(const char* host = "localhost", long not_before = -60, long not_after = 3600);

} // namespace celeritas::test
