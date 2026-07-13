#include "fluxcache/store.hpp"
#include <algorithm>
#include <cmath>
#include <limits>
#include <mutex>
#include <stdexcept>

namespace fluxcache {
namespace {
constexpr std::size_t kLruSampleSize = 8;
std::size_t entry_bytes(std::string_view k, std::string_view v) { return k.size() + v.size(); }
std::int64_t ttl_value(const Entry& e) {
  if (!e.expiry) return -1;
  auto left = std::chrono::duration_cast<std::chrono::seconds>(*e.expiry - SteadyClock::now()).count();
  return std::max<std::int64_t>(0, left);
}
template <typename Map>
void evict_oldest(Map& data, std::size_t& bytes, std::size_t required,
                  std::size_t limit, std::atomic<std::uint64_t>& evictions) {
  while (!data.empty() && bytes + required > limit) {
    auto victim = data.begin();
    auto oldest = victim->second.last_access.load(std::memory_order_relaxed);
    std::size_t seen = 0;
    for (auto it = data.begin(); it != data.end() && seen++ < kLruSampleSize; ++it) {
      auto access = it->second.last_access.load(std::memory_order_relaxed);
      if (access < oldest) { victim = it; oldest = access; }
    }
    bytes -= entry_bytes(victim->first, victim->second.value);
    data.erase(victim); evictions.fetch_add(1, std::memory_order_relaxed);
  }
}
}

GlobalMutexStore::GlobalMutexStore(std::size_t limit) : limit_(limit) {}
std::optional<std::string> GlobalMutexStore::get(std::string_view key) {
  std::lock_guard lock(mutex_); auto it = data_.find(std::string(key));
  if (it == data_.end() || (it->second.expiry && *it->second.expiry <= SteadyClock::now())) {
    if (it != data_.end()) { bytes_ -= entry_bytes(it->first, it->second.value); data_.erase(it); expirations_++; }
    misses_++; return {};
  }
  it->second.last_access.store(++clock_, std::memory_order_relaxed); hits_++; return it->second.value;
}
SetResult GlobalMutexStore::set(std::string key, std::string value, std::optional<std::chrono::milliseconds> ttl) {
  std::optional<SteadyClock::time_point> ex; std::optional<SystemClock::time_point> wall;
  if (ttl) { ex = SteadyClock::now() + *ttl; wall = SystemClock::now() + *ttl; }
  std::uint64_t ver;
  { std::lock_guard lock(mutex_); auto required = entry_bytes(key, value); if (required > limit_) return {};
    auto old = data_.find(key); if (old != data_.end()) { bytes_ -= entry_bytes(old->first, old->second.value); data_.erase(old); }
    evict_oldest(data_, bytes_, required, limit_, evictions_); ver = ++version_;
    Entry e(std::move(value), ver, ex, wall); e.last_access.store(++clock_); bytes_ += entry_bytes(key, e.value); data_.emplace(key, std::move(e)); mutations_++; }
  if (ex && callback_) callback_(std::move(key), ver, *ex);
  return {true, ver};
}
std::size_t GlobalMutexStore::erase(std::span<const std::string> keys) { std::lock_guard lock(mutex_); std::size_t n=0; for(auto& k:keys){auto it=data_.find(k);if(it!=data_.end()){bytes_-=entry_bytes(it->first,it->second.value);data_.erase(it);++n;}} mutations_+=n;return n; }
ExpireResult GlobalMutexStore::expire(std::string_view key, std::chrono::milliseconds ttl) { auto ex=SteadyClock::now()+ttl; auto wall=SystemClock::now()+ttl; std::uint64_t v; {std::lock_guard lock(mutex_);auto it=data_.find(std::string(key));if(it==data_.end())return{};v=++version_;it->second.version=v;it->second.expiry=ex;it->second.wall_expiry=wall;mutations_++;} if(callback_)callback_(std::string(key),v,ex);return{true,v}; }
std::int64_t GlobalMutexStore::ttl(std::string_view key) { std::lock_guard lock(mutex_);auto it=data_.find(std::string(key));if(it==data_.end()||(it->second.expiry&&*it->second.expiry<=SteadyClock::now()))return-2;return ttl_value(it->second); }
StoreStats GlobalMutexStore::stats() const { std::lock_guard lock(mutex_);return{hits_,misses_,mutations_,expirations_,evictions_,data_.size(),bytes_}; }
std::vector<std::pair<std::string,Entry>> GlobalMutexStore::snapshot() const { std::lock_guard lock(mutex_);return{data_.begin(),data_.end()}; }
void GlobalMutexStore::restore(std::string k, Entry e){std::lock_guard lock(mutex_);auto old=data_.find(k);if(old!=data_.end()){bytes_-=entry_bytes(old->first,old->second.value);data_.erase(old);}bytes_+=entry_bytes(k,e.value);version_.store(std::max(version_.load(),e.version));data_.emplace(std::move(k),std::move(e));}
bool GlobalMutexStore::erase_if_version(std::string_view k,std::uint64_t v,SteadyClock::time_point ex){std::lock_guard lock(mutex_);auto it=data_.find(std::string(k));if(it==data_.end()||it->second.version!=v||it->second.expiry!=ex)return false;bytes_-=entry_bytes(it->first,it->second.value);data_.erase(it);expirations_++;return true;}

SharedMutexStore::SharedMutexStore(std::size_t limit) : limit_(limit) {}
std::optional<std::string> SharedMutexStore::get(std::string_view key){std::uint64_t v=0;std::optional<SteadyClock::time_point> ex;{std::shared_lock lock(mutex_);auto it=data_.find(std::string(key));if(it==data_.end()){misses_++;return{};}if(it->second.expiry&&*it->second.expiry<=SteadyClock::now()){v=it->second.version;ex=it->second.expiry;}else{it->second.last_access.store(++clock_,std::memory_order_relaxed);hits_++;return it->second.value;}}erase_if_version(key,v,*ex);misses_++;return{};}
SetResult SharedMutexStore::set(std::string key,std::string value,std::optional<std::chrono::milliseconds> ttl){std::optional<SteadyClock::time_point> ex;std::optional<SystemClock::time_point> wall;if(ttl){ex=SteadyClock::now()+*ttl;wall=SystemClock::now()+*ttl;}std::uint64_t v;{std::unique_lock lock(mutex_);auto required=entry_bytes(key,value);if(required>limit_)return{};auto old=data_.find(key);if(old!=data_.end()){bytes_-=entry_bytes(old->first,old->second.value);data_.erase(old);}evict_oldest(data_,bytes_,required,limit_,evictions_);v=++version_;Entry e(std::move(value),v,ex,wall);e.last_access.store(++clock_);bytes_+=entry_bytes(key,e.value);data_.emplace(key,std::move(e));mutations_++;}if(ex&&callback_)callback_(std::move(key),v,*ex);return{true,v};}
std::size_t SharedMutexStore::erase(std::span<const std::string> keys){std::unique_lock lock(mutex_);std::size_t n=0;for(auto&k:keys){auto it=data_.find(k);if(it!=data_.end()){bytes_-=entry_bytes(it->first,it->second.value);data_.erase(it);n++;}}mutations_+=n;return n;}
ExpireResult SharedMutexStore::expire(std::string_view key,std::chrono::milliseconds ttl){auto ex=SteadyClock::now()+ttl;auto wall=SystemClock::now()+ttl;std::uint64_t v;{std::unique_lock lock(mutex_);auto it=data_.find(std::string(key));if(it==data_.end())return{};v=++version_;it->second.version=v;it->second.expiry=ex;it->second.wall_expiry=wall;mutations_++;}if(callback_)callback_(std::string(key),v,ex);return{true,v};}
std::int64_t SharedMutexStore::ttl(std::string_view key){std::shared_lock lock(mutex_);auto it=data_.find(std::string(key));if(it==data_.end()||(it->second.expiry&&*it->second.expiry<=SteadyClock::now()))return-2;return ttl_value(it->second);}
StoreStats SharedMutexStore::stats()const{std::shared_lock lock(mutex_);return{hits_,misses_,mutations_,expirations_,evictions_,data_.size(),bytes_};}
std::vector<std::pair<std::string,Entry>> SharedMutexStore::snapshot()const{std::shared_lock lock(mutex_);return{data_.begin(),data_.end()};}
void SharedMutexStore::restore(std::string k,Entry e){std::unique_lock lock(mutex_);auto old=data_.find(k);if(old!=data_.end()){bytes_-=entry_bytes(old->first,old->second.value);data_.erase(old);}bytes_+=entry_bytes(k,e.value);version_.store(std::max(version_.load(),e.version));data_.emplace(std::move(k),std::move(e));}
bool SharedMutexStore::erase_if_version(std::string_view k,std::uint64_t v,SteadyClock::time_point ex){std::unique_lock lock(mutex_);auto it=data_.find(std::string(k));if(it==data_.end()||it->second.version!=v||it->second.expiry!=ex)return false;bytes_-=entry_bytes(it->first,it->second.value);data_.erase(it);expirations_++;return true;}

ShardedStore::ShardedStore(std::size_t count,std::size_t limit):shard_limit_(limit/count){if(count==0||(count&(count-1)))throw std::invalid_argument("shards must be a power of two");for(std::size_t i=0;i<count;i++)shards_.push_back(std::make_unique<Shard>());}
std::size_t ShardedStore::index(std::string_view key)const{return std::hash<std::string_view>{}(key)&(shards_.size()-1);}
void ShardedStore::evict(Shard&s,std::size_t required){evict_oldest(s.data,s.bytes,required,shard_limit_,evictions_);}
std::optional<std::string> ShardedStore::get(std::string_view key){auto&i=*shards_[index(key)];std::uint64_t v=0;std::optional<SteadyClock::time_point> ex;{std::shared_lock lock(i.mutex);auto it=i.data.find(std::string(key));if(it==i.data.end()){misses_++;return{};}if(it->second.expiry&&*it->second.expiry<=SteadyClock::now()){v=it->second.version;ex=it->second.expiry;}else{it->second.last_access.store(++clock_,std::memory_order_relaxed);hits_++;return it->second.value;}}erase_if_version(key,v,*ex);misses_++;return{};}
SetResult ShardedStore::set(std::string key,std::string value,std::optional<std::chrono::milliseconds> ttl){auto idx=index(key);auto&s=*shards_[idx];std::optional<SteadyClock::time_point>ex;std::optional<SystemClock::time_point>wall;if(ttl){ex=SteadyClock::now()+*ttl;wall=SystemClock::now()+*ttl;}std::uint64_t v;{std::unique_lock lock(s.mutex);auto required=entry_bytes(key,value);if(required>shard_limit_)return{};auto old=s.data.find(key);if(old!=s.data.end()){s.bytes-=entry_bytes(old->first,old->second.value);s.data.erase(old);}evict(s,required);v=++version_;Entry e(std::move(value),v,ex,wall);e.last_access.store(++clock_);s.bytes+=entry_bytes(key,e.value);s.data.emplace(key,std::move(e));mutations_++;}if(ex&&callback_)callback_(std::move(key),v,*ex);return{true,v};}
std::size_t ShardedStore::erase(std::span<const std::string> keys){std::vector<std::size_t> ids;for(auto&k:keys)ids.push_back(index(k));std::sort(ids.begin(),ids.end());ids.erase(std::unique(ids.begin(),ids.end()),ids.end());std::vector<std::unique_lock<std::shared_mutex>> locks;for(auto id:ids)locks.emplace_back(shards_[id]->mutex);std::size_t n=0;for(auto&k:keys){auto&s=*shards_[index(k)];auto it=s.data.find(k);if(it!=s.data.end()){s.bytes-=entry_bytes(it->first,it->second.value);s.data.erase(it);n++;}}mutations_+=n;return n;}
ExpireResult ShardedStore::expire(std::string_view key,std::chrono::milliseconds ttl){auto ex=SteadyClock::now()+ttl;auto wall=SystemClock::now()+ttl;auto&s=*shards_[index(key)];std::uint64_t v;{std::unique_lock lock(s.mutex);auto it=s.data.find(std::string(key));if(it==s.data.end())return{};v=++version_;it->second.version=v;it->second.expiry=ex;it->second.wall_expiry=wall;mutations_++;}if(callback_)callback_(std::string(key),v,ex);return{true,v};}
std::int64_t ShardedStore::ttl(std::string_view key){auto&s=*shards_[index(key)];std::shared_lock lock(s.mutex);auto it=s.data.find(std::string(key));if(it==s.data.end()||(it->second.expiry&&*it->second.expiry<=SteadyClock::now()))return-2;return ttl_value(it->second);}
StoreStats ShardedStore::stats()const{StoreStats r{hits_,misses_,mutations_,expirations_,evictions_};for(auto&s:shards_){std::shared_lock lock(s->mutex);r.entries+=s->data.size();r.memory_bytes+=s->bytes;}return r;}
std::vector<std::pair<std::string,Entry>> ShardedStore::snapshot()const{std::vector<std::pair<std::string,Entry>> r;for(auto&s:shards_){std::shared_lock lock(s->mutex);r.insert(r.end(),s->data.begin(),s->data.end());}return r;}
void ShardedStore::restore(std::string k,Entry e){auto&s=*shards_[index(k)];std::unique_lock lock(s.mutex);auto old=s.data.find(k);if(old!=s.data.end()){s.bytes-=entry_bytes(old->first,old->second.value);s.data.erase(old);}s.bytes+=entry_bytes(k,e.value);version_.store(std::max(version_.load(),e.version));s.data.emplace(std::move(k),std::move(e));}
bool ShardedStore::erase_if_version(std::string_view k,std::uint64_t v,SteadyClock::time_point ex){auto&s=*shards_[index(k)];std::unique_lock lock(s.mutex);auto it=s.data.find(std::string(k));if(it==s.data.end()||it->second.version!=v||it->second.expiry!=ex)return false;s.bytes-=entry_bytes(it->first,it->second.value);s.data.erase(it);expirations_++;return true;}
}
