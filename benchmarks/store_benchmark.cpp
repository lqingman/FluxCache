#include "fluxcache/store.hpp"
#include <benchmark/benchmark.h>
#include <memory>
using namespace fluxcache;
static void ShardedMixed(benchmark::State&s){ShardedStore store(s.range(2));std::uint64_t i=0;for(auto _:s){auto key=std::to_string(i++%10000);if(i%100<static_cast<std::uint64_t>(s.range(0)))benchmark::DoNotOptimize(store.get(key));else benchmark::DoNotOptimize(store.set(std::move(key),"value",{}));}}
BENCHMARK(ShardedMixed)->Args({90,10,16})->Args({90,10,64})->Args({90,10,256})->Args({50,50,64})->Args({10,90,64})->ThreadRange(1,8);
BENCHMARK_MAIN();
