cmake_minimum_required(VERSION 3.25)
project(Celeritas VERSION 0.1.0 LANGUAGES CXX)

if(PROJECT_IS_TOP_LEVEL AND NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
	set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "" FORCE)
endif()

include(cmake/LudiarsCxxBaseline.cmake)
include(cmake/CeleritasDependencies.cmake)

option(CELERITAS_BUILD_TESTS "Build the tests" ${PROJECT_IS_TOP_LEVEL})
option(CELERITAS_BUILD_BENCH "Build the benchmarks" OFF)
option(CELERITAS_BUILD_FUZZERS "Build the libFuzzer executables (Clang only)" OFF)

if(WIN32)
	set(celeritas_os windows)
elseif(CMAKE_SYSTEM_NAME STREQUAL "Linux")
	set(celeritas_os linux)
else()
	message(FATAL_ERROR "Celeritas: 同じ PC の経路は Windows と Linux だけに実装がある (今は ${CMAKE_SYSTEM_NAME})")
endif()

add_library(celeritas STATIC
	src/version.cpp
	src/link/link.cpp
	src/local/ring.cpp
	src/local/region_${celeritas_os}.cpp
	src/local/pipe_${celeritas_os}.cpp
	src/local/offer.cpp
	src/local/handshake.cpp
	src/local/reactor.cpp
	src/local/pipe_route.cpp
	src/local/ring_route.cpp
	src/local/local_host.cpp
	src/remote/dialer.cpp
	src/remote/web_socket_route.cpp
	src/remote/remote_host.cpp
	src/session/names.cpp
	src/session/workers.cpp
	src/session/reply.cpp
	src/session/inbound.cpp
	src/session/outbound.cpp
	src/session/deadlines.cpp
	src/session/peer.cpp
	src/session/node.cpp
	src/chain/ticker.cpp
	src/chain/chain_service.cpp
	src/chain/screen_desk.cpp
	src/chain/service_core.cpp
	src/chain/service_core_screen.cpp
	src/chain/chain_client.cpp
	src/chain/chain_relay.cpp
)
add_library(Celeritas::celeritas ALIAS celeritas)
target_include_directories(celeritas PUBLIC include PRIVATE src)
target_link_libraries(celeritas
	PUBLIC portus::portus ludiars_cxx_usage
	PRIVATE Lorica::boundary Lorica::contracts OpenSSL::SSL OpenSSL::Crypto Threads::Threads ludiars_cxx_warnings)

# OS の定義は、このリポのターゲットだけに付ける
function(celeritas_configure_target target)
	if(WIN32)
		target_compile_definitions(${target} PRIVATE NOMINMAX WIN32_LEAN_AND_MEAN _WIN32_WINNT=0x0A00)
		target_link_libraries(${target} PRIVATE ws2_32 advapi32)
	endif()
	if(MSVC)
		# C4324: 共有メモリの位置は、キャッシュの行に合わせてわざと隙間を空けている (ring.hpp)
		target_compile_options(${target} PRIVATE /bigobj /wd4324)
	endif()
	lorica_harden_target(${target})
endfunction()

# 試験を登録する。Lorica の契約の実行時は共有ライブラリで、Windows では rpath が無いので、置き場所を PATH に足す。
# 見つからない DLL の知らせは窓で出て、押す人の居ない CI では止まったままになる
function(celeritas_register_test name)
	add_test(NAME celeritas.${name} COMMAND ${ARGN})
	# 終わらない試験を止めるため。CPU を 16 本で埋めた Windows でも、一番長い node が 4 分で終わる
	set_tests_properties(celeritas.${name} PROPERTIES TIMEOUT 900)
	if(WIN32)
		set_tests_properties(celeritas.${name} PROPERTIES
			ENVIRONMENT_MODIFICATION "PATH=path_list_prepend:$<TARGET_FILE_DIR:Lorica::contracts>")
	endif()
endfunction()

celeritas_configure_target(celeritas)
ludiars_cxx_mark_warnings_compliant(celeritas)

if(CELERITAS_BUILD_TESTS)
	target_compile_definitions(celeritas PRIVATE CELERITAS_TEST_OBSERVE_CONNECTIONS)
	enable_testing()
	add_subdirectory(tests)
	add_subdirectory(fuzz)
endif()
if(CELERITAS_BUILD_BENCH)
	add_subdirectory(bench)
endif()
if(CELERITAS_BUILD_FUZZERS AND NOT CELERITAS_BUILD_TESTS)
	enable_testing()
	add_subdirectory(fuzz)
endif()

if(PROJECT_IS_TOP_LEVEL)
	ludiars_cxx_check_targets(PREFIX celeritas MODE FATAL_ERROR)
endif()
