cmake_minimum_required(VERSION 3.20)
project(finstream_engine LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

# -DFINSTREAM_SANITIZE=address,undefined   or   -DFINSTREAM_SANITIZE=thread
set(FINSTREAM_SANITIZE "" CACHE STRING "Comma-separated -fsanitize= list (empty = off)")
# libFuzzer target; needs a clang that ships libFuzzer (not Apple clang)
option(FINSTREAM_LIBFUZZER "Build the libFuzzer protocol target" OFF)

include(FetchContent)
FetchContent_Declare(nlohmann_json
  URL https://github.com/nlohmann/json/releases/download/v3.11.3/json.tar.xz
  URL_HASH SHA256=d6c65aca6b1ed68e7a182f4757257b107ae403032760ed6ef121c9d55e81757d
  DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
FetchContent_MakeAvailable(nlohmann_json)
find_package(Threads REQUIRED)

add_compile_options(-Wall -Wextra)
if(FINSTREAM_SANITIZE)
  add_compile_options(-fsanitize=${FINSTREAM_SANITIZE} -fno-omit-frame-pointer -fno-sanitize-recover=all -g)
  add_link_options(-fsanitize=${FINSTREAM_SANITIZE})
endif()

add_library(engine_core INTERFACE)
target_include_directories(engine_core INTERFACE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(engine_core INTERFACE nlohmann_json::nlohmann_json Threads::Threads)

add_executable(engine main.cpp)
add_executable(replay replay.cpp)
add_executable(test_orderbook test_orderbook.cpp)
add_executable(test_spsc_stress test_spsc_stress.cpp)
add_executable(test_redis_client test_redis_client.cpp)   # needs a live redis; not in ctest
add_executable(fuzz_protocol fuzz/fuzz_protocol.cpp)
add_executable(bench_orderbook bench/bench_orderbook.cpp)
add_executable(bench_parse bench/bench_parse.cpp)
foreach(t engine replay test_orderbook test_spsc_stress test_redis_client fuzz_protocol bench_orderbook bench_parse)
  target_link_libraries(${t} PRIVATE engine_core)
endforeach()
target_compile_options(bench_orderbook PRIVATE -O3 -DNDEBUG)
target_compile_options(bench_parse PRIVATE -O3 -DNDEBUG)

if(FINSTREAM_LIBFUZZER)
  add_executable(fuzz_protocol_libfuzzer fuzz/fuzz_protocol.cpp)
  target_link_libraries(fuzz_protocol_libfuzzer PRIVATE engine_core)
  target_compile_definitions(fuzz_protocol_libfuzzer PRIVATE FINSTREAM_LIBFUZZER)
  target_compile_options(fuzz_protocol_libfuzzer PRIVATE -fsanitize=fuzzer,address,undefined -g)
  target_link_options(fuzz_protocol_libfuzzer PRIVATE -fsanitize=fuzzer,address,undefined)
endif()

enable_testing()
add_test(NAME orderbook COMMAND test_orderbook)
add_test(NAME spsc_stress COMMAND test_spsc_stress 2000000)
add_test(NAME fuzz_protocol COMMAND fuzz_protocol 300000)
