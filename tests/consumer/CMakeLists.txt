# 使う側から取り込めることを確かめる。サービスと同じく、Lorica をソースのまま取り込み、Lapilli と一緒に使う。
#   cmake -S tests/consumer -B build-consumer -DLORICA_SOURCE_DIR=<Lorica> [-DLAPILLI_SOURCE_DIR=<Lapilli>]
cmake_minimum_required(VERSION 3.25)
project(celeritas_consumer LANGUAGES C CXX)

set(LORICA_SOURCE_DIR "" CACHE PATH "Lorica checkout")
set(LAPILLI_SOURCE_DIR "" CACHE PATH "Lapilli checkout (empty = without Lapilli)")
set(LORICA_BUILD_TESTS OFF CACHE BOOL "" FORCE)
add_subdirectory("${LORICA_SOURCE_DIR}" lorica)
include("${LORICA_SOURCE_DIR}/cmake/LoricaHardening.cmake")
if(LAPILLI_SOURCE_DIR)
	set(LAPILLI_NATIVE_TESTS OFF CACHE BOOL "" FORCE)
	add_subdirectory("${LAPILLI_SOURCE_DIR}/native" lapilli)
endif()
add_subdirectory("${CMAKE_CURRENT_SOURCE_DIR}/../.." celeritas)

add_executable(consumer main.cpp)
target_link_libraries(consumer PRIVATE Celeritas::celeritas)
if(LAPILLI_SOURCE_DIR)
	target_compile_definitions(consumer PRIVATE WITH_LAPILLI)
	target_link_libraries(consumer PRIVATE Lapilli::net lapilli_boost)
endif()
enable_testing()
add_test(NAME consumer COMMAND consumer)
