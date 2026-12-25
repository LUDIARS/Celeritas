// Domain: verification
// 自分と同じ実行ファイルを、別の引数で起動した子のプロセス。壊すときに止める。
#pragma once

#include <memory>
#include <string>

namespace celeritas::test {

class Child {
public:
    /** 引数は空白を含まない。 */
    explicit Child(const std::string& argument);
    ~Child();
    Child(const Child&) = delete;
    Child& operator=(const Child&) = delete;
    /** 片付けをさせずに、その場で落とす。 */
    void kill();

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace celeritas::test
