#pragma once

#include "fluxcache/types.hpp"
#include <functional>
#include <memory>
#include <shared_mutex>
#include <span>
#include <unordered_map>
#include <vector>

namespace fluxcache {
using ExpiryCallback = std::function<void(std::string, std::uint64_t,
                                          SteadyClock::time_point)>;

class IKVStore {
public:
  virtual ~IKVStore() = default;
  virtual std::optional<std::string> get(std::string_view key) = 0;
  virtual SetResult set(std::string key, std::string value,
                        std::optional<std::chrono::milliseconds> ttl = {}) = 0;
  virtual std::size_t erase(std::span<const std::string> keys) = 0;
  virtual ExpireResult expire(std::string_view key,
                              std::chrono::milliseconds ttl) = 0;
  virtual std::int64_t ttl(std::string_view key) = 0;
  virtual StoreStats stats() const = 0;
  virtual std::vector<std::pair<std::string, Entry>> snapshot() const = 0;
  virtual void restore(std::string key, Entry entry) = 0;
  virtual bool erase_if_version(std::string_view key, std::uint64_t version,
                                SteadyClock::time_point expiry) = 0;
  virtual void set_expiry_callback(ExpiryCallback callback) = 0;
};

class GlobalMutexStore final : public IKVStore {
public:
  explicit GlobalMutexStore(std::size_t memory_limit = 64U << 20);
  std::optional<std::string> get(std::string_view) override;
  SetResult set(std::string, std::string, std::optional<std::chrono::milliseconds>) override;
  std::size_t erase(std::span<const std::string>) override;
  ExpireResult expire(std::string_view, std::chrono::milliseconds) override;
  std::int64_t ttl(std::string_view) override;
  StoreStats stats() const override;
  std::vector<std::pair<std::string, Entry>> snapshot() const override;
  void restore(std::string, Entry) override;
  bool erase_if_version(std::string_view, std::uint64_t, SteadyClock::time_point) override;
  void set_expiry_callback(ExpiryCallback cb) override { callback_ = std::move(cb); }
private:
  mutable std::mutex mutex_;
  std::unordered_map<std::string, Entry> data_;
  std::size_t limit_, bytes_{};
  std::atomic<std::uint64_t> version_{0}, clock_{0}, hits_{0}, misses_{0}, mutations_{0}, expirations_{0}, evictions_{0};
  ExpiryCallback callback_;
};

class SharedMutexStore final : public IKVStore {
public:
  explicit SharedMutexStore(std::size_t memory_limit = 64U << 20);
  std::optional<std::string> get(std::string_view) override;
  SetResult set(std::string, std::string, std::optional<std::chrono::milliseconds>) override;
  std::size_t erase(std::span<const std::string>) override;
  ExpireResult expire(std::string_view, std::chrono::milliseconds) override;
  std::int64_t ttl(std::string_view) override;
  StoreStats stats() const override;
  std::vector<std::pair<std::string, Entry>> snapshot() const override;
  void restore(std::string, Entry) override;
  bool erase_if_version(std::string_view, std::uint64_t, SteadyClock::time_point) override;
  void set_expiry_callback(ExpiryCallback cb) override { callback_ = std::move(cb); }
private:
  mutable std::shared_mutex mutex_;
  std::unordered_map<std::string, Entry> data_;
  std::size_t limit_, bytes_{};
  std::atomic<std::uint64_t> version_{0}, clock_{0}, hits_{0}, misses_{0}, mutations_{0}, expirations_{0}, evictions_{0};
  ExpiryCallback callback_;
};

class ShardedStore final : public IKVStore {
public:
  explicit ShardedStore(std::size_t shards = 64, std::size_t memory_limit = 64U << 20);
  std::optional<std::string> get(std::string_view) override;
  SetResult set(std::string, std::string, std::optional<std::chrono::milliseconds>) override;
  std::size_t erase(std::span<const std::string>) override;
  ExpireResult expire(std::string_view, std::chrono::milliseconds) override;
  std::int64_t ttl(std::string_view) override;
  StoreStats stats() const override;
  std::vector<std::pair<std::string, Entry>> snapshot() const override;
  void restore(std::string, Entry) override;
  bool erase_if_version(std::string_view, std::uint64_t, SteadyClock::time_point) override;
  void set_expiry_callback(ExpiryCallback cb) override { callback_ = std::move(cb); }
private:
  struct Shard { mutable std::shared_mutex mutex; std::unordered_map<std::string, Entry> data; std::size_t bytes{}; };
  std::size_t index(std::string_view key) const;
  void evict(Shard&, std::size_t required);
  std::vector<std::unique_ptr<Shard>> shards_;
  std::size_t shard_limit_;
  std::atomic<std::uint64_t> version_{0}, clock_{0}, hits_{0}, misses_{0}, mutations_{0}, expirations_{0}, evictions_{0};
  ExpiryCallback callback_;
};
}
