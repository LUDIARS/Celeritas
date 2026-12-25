// Domain: verification
#pragma once
#include <memory>
#include <string>
#include <vector>

namespace bench {

// 自分と同じ実行ファイルを、別の引数で起動する
class Child {
public:
    explicit Child(const std::vector<std::string>& arguments);
    ~Child();
    Child(const Child&) = delete;
    Child& operator=(const Child&) = delete;
    void kill();
    void join();

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

unsigned process_number();
void sleep_ms(int ms);

} // namespace bench
