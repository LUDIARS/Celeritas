#include "celeritas/version.hpp"

// CTest passes the CMake project version as the only argument.
int main(int argc, char** argv) {
  return argc == 2 && celeritas::version() == argv[1] ? 0 : 1;
}
