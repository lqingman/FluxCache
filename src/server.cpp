#include "fluxcache/server.hpp"
#include <algorithm>
#include <charconv>
#include <csignal>
#include <sstream>

namespace fluxcache {
namespace { std::string upper(std::string s){std::transform(s.begin(),s.end(),s.begin(),[](unsigned char c){return std::toupper(c);});return s;} bool positive(std::string_view s,std::int64_t&v){auto[p,e]=std::from_chars(s.data(),s.data()+s.size(),v);return e==std::errc{}&&p==s.data()+s.size()&&v>0;} }

class Server::Connection:public std::enable_shared_from_this<Connection>{
public:
  Connection(boost::asio::ip::tcp::socket socket,Server&s):socket_(std::move(socket)),strand_(boost::asio::make_strand(socket_.get_executor())),server_(s){}
  ~Connection(){server_.active_--;}
  void start(){server_.active_++;read();}
  void complete(std::uint64_t seq,std::string response){boost::asio::post(strand_,[self=shared_from_this(),seq,response=std::move(response)]()mutable{if(self->closed_)return;self->completed_.emplace(seq,std::move(response));if(self->completed_.size()>self->server_.config_.queue_capacity){self->close();return;}self->write_next();});}
private:
  void read(){auto self=shared_from_this();socket_.async_read_some(boost::asio::buffer(temp_),boost::asio::bind_executor(strand_,[self](boost::system::error_code ec,std::size_t n){if(ec){self->close();return;}self->buffer_.append(self->temp_.data(),n);if(self->buffer_.size()>self->server_.config_.max_connection_buffer){self->complete(self->next_request_++,error("ERR connection buffer limit"));self->close_after_write_=true;return;}while(true){auto parsed=parse_request(self->buffer_,self->server_.config_.max_frame);if(parsed.status==ParseStatus::Incomplete)break;if(parsed.status==ParseStatus::Error){self->complete(self->next_request_++,error("ERR "+parsed.error));self->close_after_write_=true;break;}self->buffer_.erase(0,parsed.consumed);auto seq=self->next_request_++;if(!self->server_.queue_.try_push({self,seq,std::move(parsed.args)})){self->server_.rejected_++;self->complete(seq,error("BUSY request queue full"));}}if(!self->close_after_write_)self->read();}));}
  void write_next(){if(writing_)return;auto it=completed_.find(next_response_);if(it==completed_.end())return;writing_=true;write_buffer_=std::move(it->second);completed_.erase(it);auto self=shared_from_this();boost::asio::async_write(socket_,boost::asio::buffer(write_buffer_),boost::asio::bind_executor(strand_,[self](boost::system::error_code ec,std::size_t){self->writing_=false;if(ec)return self->close();self->next_response_++;if(self->close_after_write_&&self->next_response_==self->next_request_)return self->close();self->write_next();}));}
  void close(){if(closed_)return;closed_=true;boost::system::error_code ignored;socket_.shutdown(boost::asio::ip::tcp::socket::shutdown_both,ignored);socket_.close(ignored);}
  boost::asio::ip::tcp::socket socket_;boost::asio::strand<boost::asio::any_io_executor> strand_;Server&server_;std::array<char,8192>temp_{};std::string buffer_,write_buffer_;std::map<std::uint64_t,std::string>completed_;std::uint64_t next_request_{},next_response_{};bool writing_{},closed_{},close_after_write_{};
};

Server::Server(ServerConfig c):config_(std::move(c)),acceptor_(io_),store_(config_.shards,config_.memory_limit),expiration_(store_),persistence_(config_.wal_path,config_.snapshot_path,config_.durability),queue_(config_.queue_capacity){persistence_.recover(store_);boost::asio::ip::tcp::endpoint endpoint(boost::asio::ip::make_address(config_.address),config_.port);acceptor_.open(endpoint.protocol());acceptor_.set_option(boost::asio::socket_base::reuse_address(true));acceptor_.bind(endpoint);acceptor_.listen();}
Server::~Server(){stop();}
void Server::accept(){acceptor_.async_accept([this](boost::system::error_code ec,boost::asio::ip::tcp::socket socket){if(!ec)std::make_shared<Connection>(std::move(socket),*this)->start();if(!stopping_)accept();});}
void Server::run(){accept();for(std::size_t i=0;i<config_.workers;i++)workers_.emplace_back([this](std::stop_token st){worker(st);});snapshot_thread_=std::jthread([this](std::stop_token st){snapshot_loop(st);});for(std::size_t i=1;i<config_.io_threads;i++)io_threads_.emplace_back([this]{io_.run();});io_.run();}
void Server::stop(){if(stopping_.exchange(true))return;boost::asio::post(io_,[this]{boost::system::error_code e;acceptor_.close(e);});queue_.shutdown();for(auto&w:workers_)w.request_stop();snapshot_thread_.request_stop();persistence_.flush();io_.stop();}
void Server::worker(std::stop_token st){while(!st.stop_requested()){auto work=queue_.pop();if(!work)break;auto response=execute(work->args);requests_++;work->connection->complete(work->sequence,std::move(response));}}
void Server::snapshot_loop(std::stop_token st){while(!st.stop_requested()){for(int i=0;i<config_.snapshot_interval.count()&&!st.stop_requested();i++)std::this_thread::sleep_for(std::chrono::seconds(1));if(!st.stop_requested())persistence_.snapshot(store_);}}
std::string Server::execute(const std::vector<std::string>&a){if(a.empty())return error("ERR empty command");auto cmd=upper(a[0]);
 if(cmd=="PING"){if(a.size()==1)return simple("PONG");if(a.size()==2)return bulk(a[1]);return error("ERR wrong number of arguments");}
 if(cmd=="GET"){if(a.size()!=2)return error("ERR wrong number of arguments");auto v=store_.get(a[1]);return v?bulk(*v):null_bulk();}
 if(cmd=="SET"){if(a.size()!=3&&a.size()!=5)return error("ERR syntax error");std::optional<std::chrono::milliseconds> ttl;if(a.size()==5){std::int64_t n;if(!positive(a[4],n))return error("ERR invalid expiry");auto unit=upper(a[3]);if(unit=="EX")ttl=std::chrono::seconds(n);else if(unit=="PX")ttl=std::chrono::milliseconds(n);else return error("ERR syntax error");}std::lock_guard lock(commit_mutex_);auto r=store_.set(a[1],a[2],ttl);if(!r.stored)return error("ERR entry exceeds shard budget");std::optional<SystemClock::time_point> wall;if(ttl)wall=SystemClock::now()+*ttl;persistence_.append({MutationType::Upsert,a[1],a[2],wall});return simple("OK");}
 if(cmd=="DEL"){if(a.size()<2)return error("ERR wrong number of arguments");std::lock_guard lock(commit_mutex_);std::span<const std::string>keys(a.data()+1,a.size()-1);auto n=store_.erase(keys);for(std::size_t i=1;i<a.size();i++)persistence_.append({MutationType::Delete,a[i],{}, {}});return integer(n);}
 if(cmd=="EXPIRE"){if(a.size()!=3)return error("ERR wrong number of arguments");std::int64_t n;if(!positive(a[2],n))return error("ERR invalid expiry");std::lock_guard lock(commit_mutex_);auto value=store_.get(a[1]);if(!value)return integer(0);auto duration=std::chrono::seconds(n);auto r=store_.expire(a[1],duration);if(r.updated)persistence_.append({MutationType::Upsert,a[1],*value,SystemClock::now()+duration});return integer(r.updated);}
 if(cmd=="TTL"){if(a.size()!=2)return error("ERR wrong number of arguments");return integer(store_.ttl(a[1]));}
 if(cmd=="STATS"){if(a.size()!=1)return error("ERR wrong number of arguments");auto s=store_.stats();std::ostringstream o;o<<"requests="<<requests_<<" hits="<<s.hits<<" misses="<<s.misses<<" mutations="<<s.mutations<<" expirations="<<s.expirations<<" evictions="<<s.evictions<<" rejected="<<rejected_<<" active_connections="<<active_<<" queue_depth="<<queue_.size()<<" queue_capacity="<<queue_.capacity()<<" entries="<<s.entries<<" memory_bytes="<<s.memory_bytes<<" ttl_heap_size="<<expiration_.heap_size()<<" ttl_stale_records="<<expiration_.stale_discarded()<<" wal_sequence="<<persistence_.sequence()<<" uptime_seconds="<<std::chrono::duration_cast<std::chrono::seconds>(SteadyClock::now()-started_).count();return bulk(o.str());}
 return error("ERR unknown command");}
}
