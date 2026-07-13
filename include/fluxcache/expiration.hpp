#pragma once
#include "fluxcache/store.hpp"
#include <condition_variable>
#include <mutex>
#include <queue>
#include <thread>

namespace fluxcache {
class ExpirationManager {
public:
  explicit ExpirationManager(IKVStore& store) : store_(store), thread_([this](std::stop_token st){run(st);}) {
    store_.set_expiry_callback([this](std::string k,std::uint64_t v,SteadyClock::time_point e){schedule(std::move(k),v,e);});
  }
  ~ExpirationManager(){store_.set_expiry_callback({});thread_.request_stop();cv_.notify_all();}
  void schedule(std::string key,std::uint64_t version,SteadyClock::time_point expiry){std::lock_guard lock(mutex_);heap_.push({expiry,std::move(key),version});cv_.notify_one();}
  std::uint64_t heap_size()const{std::lock_guard lock(mutex_);return heap_.size();}
  std::uint64_t stale_discarded()const{return stale_.load();}
private:
  struct Item{SteadyClock::time_point expiry;std::string key;std::uint64_t version;bool operator>(const Item&o)const{return expiry>o.expiry;}};
  void run(std::stop_token st){std::unique_lock lock(mutex_);while(!st.stop_requested()){if(heap_.empty()){cv_.wait(lock,[&]{return st.stop_requested()||!heap_.empty();});continue;}auto deadline=heap_.top().expiry;if(cv_.wait_until(lock,deadline,[&]{return st.stop_requested()||heap_.empty()||heap_.top().expiry<deadline;}))continue;auto item=heap_.top();heap_.pop();lock.unlock();if(!store_.erase_if_version(item.key,item.version,item.expiry))stale_++;lock.lock();}}
  IKVStore& store_;mutable std::mutex mutex_;std::condition_variable cv_;std::priority_queue<Item,std::vector<Item>,std::greater<Item>> heap_;std::atomic<std::uint64_t> stale_{0};std::jthread thread_;
};
}
