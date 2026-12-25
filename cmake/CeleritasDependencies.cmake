# 依存は Portus (フレーム・CBOR・チェーンの核・TLS・ソケット) と Lorica (契約と境界) と OpenSSL だけ。
#   - Lorica: 使う側がターゲットを持っていればそれを使う。無ければ CELERITAS_LORICA_DIR のソースか、
#     インストール済みのパッケージ (CMAKE_PREFIX_PATH) から取る。
#   - Portus: 使う側が portus::portus を持っていればそれを使う。無ければ固定した commit をソースから組み立てる。
#     FETCHCONTENT_SOURCE_DIR_PORTUS で手元の写しを指せる。
include_guard(GLOBAL)
include(FetchContent)

set(CELERITAS_LORICA_DIR "" CACHE PATH "Lorica source directory (empty: find_package)")
if(NOT TARGET Lorica::boundary)
	if(CELERITAS_LORICA_DIR)
		add_subdirectory("${CELERITAS_LORICA_DIR}" lorica EXCLUDE_FROM_ALL)
	else()
		find_package(Lorica 0.1 CONFIG REQUIRED)
	endif()
endif()
if(NOT TARGET Lorica::contracts OR NOT COMMAND lorica_harden_target)
	message(FATAL_ERROR "Celeritas: Lorica::contracts と lorica_harden_target() が要る。Lorica を契約つきで組み立てる")
endif()
if(COMMAND lorica_use_iso_cxx23)
	lorica_use_iso_cxx23()
endif()
find_package(OpenSSL 3.0 REQUIRED)
find_package(Threads REQUIRED)

if(NOT TARGET portus::portus)
	# Portus は Lorica を find_package で探す。もうターゲットがあるので、2 つ目を探させない
	if(NOT Lorica_FOUND AND NOT EXISTS "${CMAKE_FIND_PACKAGE_REDIRECTS_DIR}/lorica-config.cmake")
		file(WRITE "${CMAKE_FIND_PACKAGE_REDIRECTS_DIR}/lorica-config.cmake" "# Lorica のターゲットは使う側が用意した (CeleritasDependencies.cmake)\n")
		file(WRITE "${CMAKE_FIND_PACKAGE_REDIRECTS_DIR}/lorica-config-version.cmake" "set(PACKAGE_VERSION 0.1.0)\nset(PACKAGE_VERSION_COMPATIBLE TRUE)\n")
	endif()
	set(PORTUS_BUILD_TESTS OFF CACHE BOOL "" FORCE)
	set(PORTUS_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
	set(PORTUS_BUILD_FUZZERS OFF CACHE BOOL "" FORCE)
	set(PORTUS_WITH_POSTGRES OFF CACHE STRING "" FORCE)
	FetchContent_Declare(portus
		GIT_REPOSITORY https://github.com/LUDIARS/Portus.git
		GIT_TAG 5b3b5ef0da3fc0ae6559a1c2816bba0a64f9ea16
		SOURCE_SUBDIR cpp)
	FetchContent_MakeAvailable(portus)
endif()
