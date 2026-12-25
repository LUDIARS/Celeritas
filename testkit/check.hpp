// Domain: verification
// 試験の登録と確かめ。引数に名前の一部を渡すと、それを含むものだけを動かす。
#pragma once

#include <celeritas/identity.hpp>

#include <functional>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace celeritas::test {

struct Case {
    std::string name;
    std::function<void()> body;
};
std::vector<Case>& cases();
/** 子のプロセスの役。Child("@役:引数") で起動する。 */
std::map<std::string, void (*)(const std::string& argument)>& roles();

struct Register {
    Register(std::string name, std::function<void()> body) {
        cases().push_back({std::move(name), std::move(body)});
    }
    /** 同じ試験を、両方の経路で動かす。 */
    Register(const std::string& name, void (*body)(Route)) {
        for (const auto route : {Route::Local, Route::Remote})
            cases().push_back({name + " [" + std::string(to_string(route)) + "]",
                               [body, route] { body(route); }});
    }
};

template <class T>
std::string show(const T& value) {
    std::ostringstream out;
    if constexpr (requires { out << value; })
        out << value;
    else
        out << "<value>";
    return out.str();
}
[[noreturn]] inline void fail(const char* file, int line, const std::string& what) {
    throw std::runtime_error(std::string(file) + ":" + std::to_string(line) + ": " + what);
}

} // namespace celeritas::test

#define CELERITAS_JOIN2(a, b) a##b
#define CELERITAS_JOIN(a, b) CELERITAS_JOIN2(a, b)
#define TEST_CASE(name)                                                             \
    static void CELERITAS_JOIN(test_body_, __LINE__)();                             \
    static const ::celeritas::test::Register CELERITAS_JOIN(test_entry_, __LINE__)( \
        name, std::function<void()>(&CELERITAS_JOIN(test_body_, __LINE__)));        \
    static void CELERITAS_JOIN(test_body_, __LINE__)()
#define ROUTE_CASE(name, route)                                                     \
    static void CELERITAS_JOIN(test_body_, __LINE__)(::celeritas::Route);           \
    static const ::celeritas::test::Register CELERITAS_JOIN(test_entry_, __LINE__)( \
        name, &CELERITAS_JOIN(test_body_, __LINE__));                               \
    static void CELERITAS_JOIN(test_body_, __LINE__)(::celeritas::Route route)

#define CHECK(...)                                                                  \
    do {                                                                            \
        if (!(__VA_ARGS__))                                                         \
            ::celeritas::test::fail(__FILE__, __LINE__, "CHECK(" #__VA_ARGS__ ")"); \
    } while (false)
#define CHECK_EQ(actual, expected)                                                \
    do {                                                                          \
        const auto test_actual = (actual);                                        \
        const auto test_expected = (expected);                                    \
        if (!(test_actual == test_expected))                                      \
            ::celeritas::test::fail(                                              \
                __FILE__, __LINE__,                                               \
                #actual "\n  actual:   " + ::celeritas::test::show(test_actual) + \
                    "\n  expected: " + ::celeritas::test::show(test_expected));   \
    } while (false)
