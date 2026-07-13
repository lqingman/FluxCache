#pragma once
#include "fluxcache/store.hpp"
#include <filesystem>
#include <fstream>
#include <mutex>
#include <thread>

namespace fluxcache {
enum class DurabilityMode { EverySecond, Always };
enum class MutationType : std::uint8_t { Upsert = 1, Delete = 2 };
struct Mutation { MutationType type; std::string key; std::string value; std::optional<SystemClock::time_point> expiry; };

class Persistence {
public:
  Persistence(std::filesystem::path wal, std::filesystem::path snapshot,
              DurabilityMode mode);
  ~Persistence();
  std::uint64_t append(const Mutation& mutation);
  void flush();
  void recover(IKVStore& store);
  void snapshot(IKVStore& store);
  std::uint64_t sequence() const { return sequence_.load(); }
private:
  void open_wal();
  std::filesystem::path wal_path_, snapshot_path_;
  DurabilityMode mode_; mutable std::mutex mutex_; std::ofstream wal_;
  std::atomic<std::uint64_t> sequence_{0};
  std::jthread flusher_;
};
}
