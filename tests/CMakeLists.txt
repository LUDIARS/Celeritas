add_executable(celeritas_version_test version_test.cpp)
target_link_libraries(celeritas_version_test PRIVATE Celeritas::celeritas Lorica::boundary)
lorica_harden_target(celeritas_version_test)
add_test(NAME celeritas.version COMMAND celeritas_version_test ${PROJECT_VERSION})
