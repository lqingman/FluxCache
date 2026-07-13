#pragma once
#include "fluxcache/blocking_queue.hpp"
#include "fluxcache/expiration.hpp"
#include "fluxcache/persistence.hpp"
#include "fluxcache/protocol.hpp"
#include <boost/asio.hpp>
#include <atomic>
#include <map>

namespace fluxcache {
struct ServerConfig {
  std::string address="127.0.0.1"; std::uint16_t port=6380;
  std::size_t workers=4, io_threads=2, queue_capacity=1024, shards=64;
  std::size_t memory_limit=64U<<20, max_frame=1U<<20, max_connection_buffer=2U<<20;
  std::filesystem::path wal_path="fluxcache.wal", snapshot_path="fluxcache.snapshot";
  std::chrono::seconds snapshot_interval{60}; DurabilityMode durability=DurabilityMode::EverySecond;
};

class Server {
public:
  explicit Server(ServerConfig config); ~Server();
  void run(); void stop();
private:
  class Connection;
  struct Work { std::shared_ptr<Connection> connection; std::uint64_t sequence; std::vector<std::string> args; };
  std::string execute(const std::vector<std::string>& args);
  void accept(); void worker(std::stop_token); void snapshot_loop(std::stop_token);
  ServerConfig config_; boost::asio::io_context io_; boost::asio::ip::tcp::acceptor acceptor_;
  ShardedStore store_; ExpirationManager expiration_; Persistence persistence_;
  BoundedQueue<Work> queue_; std::vector<std::jthread> workers_, io_threads_; std::jthread snapshot_thread_;
  std::mutex commit_mutex_; std::atomic<bool> stopping_{false};
  std::atomic<std::uint64_t> requests_{0}, rejected_{0}, active_{0};
  SteadyClock::time_point started_{SteadyClock::now()};
};
}
