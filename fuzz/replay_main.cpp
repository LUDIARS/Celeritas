// Domain: verification
// libFuzzer が無い環境で、コーパスの全件をハーネスに流す。引数はコーパスのディレクトリ
//  落ちる・例外が出る・1 件も無いなら失敗
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <vector>

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size);

int main(int argc, char** argv) {
    try {
        std::size_t count = 0;
        for (int i = 1; i < argc; ++i) {
            for (const auto& entry : std::filesystem::directory_iterator(argv[i])) {
                if (!entry.is_regular_file()) continue;
                std::ifstream file(entry.path(), std::ios::binary);
                const std::vector<char> text{std::istreambuf_iterator<char>(file),
                                             std::istreambuf_iterator<char>()};
                const std::vector<std::uint8_t> bytes(text.begin(), text.end());
                LLVMFuzzerTestOneInput(bytes.data(), bytes.size());
                ++count;
            }
        }
        std::cout << "replayed " << count << " inputs\n";
        return count > 0 ? 0 : 1;
    } catch (const std::exception& error) {
        std::cerr << "replay failed: " << error.what() << "\n";
        return 1;
    }
}
