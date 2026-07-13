#include <boost/asio.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <iostream>
#include <mutex>
#include <random>
#include <thread>
#include <vector>

using Clock=std::chrono::steady_clock;
int main(int argc,char**argv){std::string host="127.0.0.1",port="6380";int connections=4,duration=5,get_ratio=90,keyspace=1000;for(int i=1;i<argc;i++){std::string a=argv[i];if(++i>=argc)break;std::string v=argv[i];if(a=="--host")host=v;else if(a=="--port")port=v;else if(a=="--connections")connections=std::stoi(v);else if(a=="--duration")duration=std::stoi(v);else if(a=="--get-ratio")get_ratio=std::stoi(v);else if(a=="--keyspace")keyspace=std::stoi(v);}std::mutex mutex;std::vector<double>latencies;std::atomic<std::uint64_t>errors{0},busy{0};auto end=Clock::now()+std::chrono::seconds(duration);std::vector<std::jthread>threads;for(int id=0;id<connections;id++)threads.emplace_back([&,id]{try{boost::asio::io_context io;boost::asio::ip::tcp::resolver resolver(io);boost::asio::ip::tcp::socket socket(io);boost::asio::connect(socket,resolver.resolve(host,port));std::mt19937 rng(id+1);std::uniform_int_distribution<int>pct(0,99),key(0,keyspace-1);while(Clock::now()<end){auto k="key:"+std::to_string(key(rng));bool get=pct(rng)<get_ratio;auto req=get?"*2\r\n$3\r\nGET\r\n$"+std::to_string(k.size())+"\r\n"+k+"\r\n":"*3\r\n$3\r\nSET\r\n$"+std::to_string(k.size())+"\r\n"+k+"\r\n$1\r\nx\r\n";auto start=Clock::now();boost::asio::write(socket,boost::asio::buffer(req));boost::asio::streambuf response;boost::asio::read_until(socket,response,"\r\n");std::istream in(&response);std::string line;std::getline(in,line);if(line.rfind("-BUSY",0)==0)busy++;std::lock_guard lock(mutex);latencies.push_back(std::chrono::duration<double,std::micro>(Clock::now()-start).count());}}catch(...){errors++;}});threads.clear();std::sort(latencies.begin(),latencies.end());auto percentile=[&](double p){return latencies.empty()?0.0:latencies[std::min(latencies.size()-1,std::size_t(p*latencies.size()))];};std::cout<<"requests="<<latencies.size()<<" throughput="<<latencies.size()/double(duration)<<"/s p50_us="<<percentile(.50)<<" p95_us="<<percentile(.95)<<" p99_us="<<percentile(.99)<<" errors="<<errors<<" busy="<<busy<<"\n";}

