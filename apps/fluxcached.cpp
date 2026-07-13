#include "fluxcache/server.hpp"
#include <charconv>
#include <csignal>
#include <iostream>

namespace { fluxcache::Server* server_ptr=nullptr; void stop_server(int){if(server_ptr)server_ptr->stop();}
template<class T> bool parse(std::string_view s,T&v){auto[p,e]=std::from_chars(s.data(),s.data()+s.size(),v);return e==std::errc{}&&p==s.data()+s.size();}}
int main(int argc,char**argv){try{fluxcache::ServerConfig c;for(int i=1;i<argc;i++){std::string a=argv[i];auto need=[&](){if(++i>=argc)throw std::runtime_error("missing value for "+a);return std::string_view(argv[i]);};if(a=="--address")c.address=need();else if(a=="--port")parse(need(),c.port);else if(a=="--workers")parse(need(),c.workers);else if(a=="--queue-capacity")parse(need(),c.queue_capacity);else if(a=="--shards")parse(need(),c.shards);else if(a=="--memory-limit")parse(need(),c.memory_limit);else if(a=="--wal")c.wal_path=need();else if(a=="--snapshot")c.snapshot_path=need();else if(a=="--snapshot-interval"){long n;parse(need(),n);c.snapshot_interval=std::chrono::seconds(n);}else if(a=="--durability"){auto v=need();c.durability=v=="always"?fluxcache::DurabilityMode::Always:fluxcache::DurabilityMode::EverySecond;}else if(a=="--help"){std::cout<<"fluxcached [--address IP] [--port N] [--workers N] [--queue-capacity N] [--shards power-of-two] [--memory-limit bytes] [--wal path] [--snapshot path] [--snapshot-interval seconds] [--durability every-second|always]\n";return 0;}else throw std::runtime_error("unknown option: "+a);}fluxcache::Server server(c);server_ptr=&server;std::signal(SIGINT,stop_server);std::signal(SIGTERM,stop_server);std::cout<<"FluxCache listening on "<<c.address<<":"<<c.port<<"\n";server.run();}catch(const std::exception&e){std::cerr<<"fluxcached: "<<e.what()<<"\n";return 1;}}

