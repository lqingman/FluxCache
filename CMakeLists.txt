cmake_minimum_required(VERSION 3.20)
project(FluxCache VERSION 0.1.0 LANGUAGES CXX)

option(FLUXCACHE_BUILD_TESTS "Build tests" ON)
option(FLUXCACHE_BUILD_BENCHMARKS "Build benchmarks" OFF)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)
find_package(Boost 1.74 REQUIRED)

add_library(fluxcache
  src/store.cpp
  src/protocol.cpp
  src/persistence.cpp
  src/server.cpp)
target_include_directories(fluxcache PUBLIC include)
target_link_libraries(fluxcache PUBLIC Boost::headers Threads::Threads)
target_compile_definitions(fluxcache PUBLIC BOOST_ASIO_NO_DEPRECATED BOOST_ERROR_CODE_HEADER_ONLY)
target_compile_options(fluxcache PRIVATE -Wall -Wextra -Wpedantic)

add_executable(fluxcached apps/fluxcached.cpp)
target_link_libraries(fluxcached PRIVATE fluxcache)

add_executable(fluxcache-load apps/load_generator.cpp)
target_link_libraries(fluxcache-load PRIVATE fluxcache)

if(FLUXCACHE_BUILD_TESTS)
  enable_testing()
  find_package(GTest REQUIRED)
  add_executable(fluxcache_tests tests/tests.cpp)
  target_link_libraries(fluxcache_tests PRIVATE fluxcache GTest::gtest_main)
  include(GoogleTest)
  gtest_discover_tests(fluxcache_tests)
endif()

if(FLUXCACHE_BUILD_BENCHMARKS)
  find_package(benchmark REQUIRED)
  add_executable(fluxcache_bench benchmarks/store_benchmark.cpp)
  target_link_libraries(fluxcache_bench PRIVATE fluxcache benchmark::benchmark)
endif()
