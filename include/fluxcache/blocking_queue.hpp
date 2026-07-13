#pragma once
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>

namespace fluxcache {
template <typename T> class BoundedQueue {
public:
  explicit BoundedQueue(std::size_t capacity) : capacity_(capacity) {}
  bool try_push(T value) {
    std::lock_guard lock(mutex_);
    if (closed_ || queue_.size() >= capacity_) return false;
    queue_.push_back(std::move(value)); not_empty_.notify_one(); return true;
  }
  std::optional<T> pop() {
    std::unique_lock lock(mutex_);
    not_empty_.wait(lock, [&] { return closed_ || !queue_.empty(); });
    if (queue_.empty()) return {};
    T value = std::move(queue_.front()); queue_.pop_front(); return value;
  }
  void shutdown() { std::lock_guard lock(mutex_); closed_ = true; not_empty_.notify_all(); }
  std::size_t size() const { std::lock_guard lock(mutex_); return queue_.size(); }
  std::size_t capacity() const { return capacity_; }
private:
  const std::size_t capacity_; mutable std::mutex mutex_;
  std::condition_variable not_empty_; std::deque<T> queue_; bool closed_{};
};
}

