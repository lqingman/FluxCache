#include "fluxcache/blocking_queue.hpp"
#include "fluxcache/protocol.hpp"
#include "fluxcache/persistence.hpp"
#include "fluxcache/store.hpp"
#include <gtest/gtest.h>
#include <thread>

using namespace std::chrono_literals;
using namespace fluxcache;
TEST(Protocol, ParsesFragmentedAndPipelinedFrames){auto incomplete=parse_request("*2\r\n$3\r\nGET\r\n$3\r\nfo");EXPECT_EQ(incomplete.status,ParseStatus::Incomplete);std::string input="*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n*1\r\n$4\r\nPING\r\n";auto first=parse_request(input);ASSERT_EQ(first.status,ParseStatus::Complete);EXPECT_EQ(first.args,(std::vector<std::string>{"GET","foo"}));auto second=parse_request(std::string_view(input).substr(first.consumed));EXPECT_EQ(second.args[0],"PING");}
TEST(Protocol, RejectsNonBulkRequests){EXPECT_EQ(parse_request("+PING\r\n").status,ParseStatus::Error);}
template<class Store>void semantics(Store&store){EXPECT_TRUE(store.set("a","one",{}).stored);EXPECT_EQ(store.get("a"),"one");EXPECT_EQ(store.ttl("a"),-1);EXPECT_TRUE(store.expire("a",20ms).updated);std::this_thread::sleep_for(30ms);EXPECT_FALSE(store.get("a"));EXPECT_EQ(store.ttl("missing"),-2);}
TEST(Store,Global){GlobalMutexStore s;semantics(s);} TEST(Store,Shared){SharedMutexStore s;semantics(s);} TEST(Store,Sharded){ShardedStore s(16);semantics(s);}
TEST(Store,RejectsOversizeEntry){ShardedStore s(2,16);EXPECT_FALSE(s.set("long-key","long-value",{}).stored);}
TEST(Store,ConcurrentReadsAndWrites){ShardedStore s(64);std::vector<std::jthread>threads;for(int t=0;t<8;t++)threads.emplace_back([&,t]{for(int i=0;i<1000;i++){auto k=std::to_string((i+t)%100);s.set(k,"v",{});(void)s.get(k);}});threads.clear();EXPECT_GT(s.stats().hits,0);}
TEST(Queue,BoundsAndShutdown){BoundedQueue<int>q(1);EXPECT_TRUE(q.try_push(1));EXPECT_FALSE(q.try_push(2));EXPECT_EQ(q.pop(),1);q.shutdown();EXPECT_FALSE(q.pop());EXPECT_FALSE(q.try_push(3));}
TEST(Persistence, WalRecovery){auto base=std::filesystem::temp_directory_path()/"fluxcache-test";auto wal=base;wal+=".wal";auto snap=base;snap+=".snapshot";std::filesystem::remove(wal);std::filesystem::remove(snap);{ShardedStore source(4);Persistence p(wal,snap,DurabilityMode::Always);source.set("key","value",{});p.append({MutationType::Upsert,"key","value",{}});p.flush();}{ShardedStore recovered(4);Persistence p(wal,snap,DurabilityMode::Always);p.recover(recovered);EXPECT_EQ(recovered.get("key"),"value");}std::filesystem::remove(wal);std::filesystem::remove(snap);}
