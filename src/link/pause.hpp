// Domain: connection
#pragma once

#include <mutex>

#if defined(_M_X64) || defined(__x86_64__)
#include <immintrin.h>
#else
#include <thread>
#endif

namespace celeritas::detail {

/** 眠らずに待つ間、CPU に「待っている」と伝える。 */
inline void pause_cpu() {
#if defined(_M_X64) || defined(__x86_64__)
    _mm_pause();
#else
    std::this_thread::yield();
#endif
}

/**
 * 短い間だけ持つ錠を取る。塞がっていたら、少し見張ってから眠る。
 * 受ける糸と送る糸が同じ錠を続けて取り合うので、毎回眠ると、起こす時間が往復の大半になる。
 */
[[nodiscard]] inline std::unique_lock<std::mutex> brief_lock(std::mutex& mutex) {
    constexpr int kTries = 100;
    std::unique_lock lock(mutex, std::try_to_lock);
    for (int n = 0; !lock.owns_lock() && n < kTries; ++n) {
        pause_cpu();
        (void)lock.try_lock();
    }
    if (!lock.owns_lock()) lock.lock();
    return lock;
}

} // namespace celeritas::detail
