#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

namespace fluxcache {
using SteadyClock = std::chrono::steady_clock;
using SystemClock = std::chrono::system_clock;

struct Entry {
  std::string value;
  std::uint64_t version{};
  std::optional<SteadyClock::time_point> expiry;
  std::optional<SystemClock::time_point> wall_expiry;
  mutable std::atomic<std::uint64_t> last_access{0};

  Entry() = default;
  Entry(std::string v, std::uint64_t ver,
        std::optional<SteadyClock::time_point> ex = std::nullopt,
        std::optional<SystemClock::time_point> wall = std::nullopt)
      : value(std::move(v)), version(ver), expiry(ex), wall_expiry(wall) {}
  Entry(const Entry& other)
      : value(other.value), version(other.version), expiry(other.expiry),
        wall_expiry(other.wall_expiry),
        last_access(other.last_access.load(std::memory_order_relaxed)) {}
  Entry& operator=(const Entry& other) {
    value = other.value; version = other.version; expiry = other.expiry;
    wall_expiry = other.wall_expiry;
    last_access.store(other.last_access.load(std::memory_order_relaxed),
                      std::memory_order_relaxed);
    return *this;
  }
};

struct StoreStats {
  std::uint64_t hits{}, misses{}, mutations{}, expirations{}, evictions{};
  std::uint64_t entries{}, memory_bytes{};
};

struct SetResult { bool stored{}; std::uint64_t version{}; };
struct ExpireResult { bool updated{}; std::uint64_t version{}; };
}

