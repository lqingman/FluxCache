#include "fluxcache/persistence.hpp"
#include <array>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <stdexcept>
#include <unistd.h>

namespace fluxcache {
namespace {
constexpr std::uint32_t kMagic=0x464c5558; constexpr std::uint16_t kVersion=1;
void u16(std::string&b,std::uint16_t v){b.push_back(char(v>>8));b.push_back(char(v));}
void u32(std::string&b,std::uint32_t v){for(int i=3;i>=0;--i)b.push_back(char(v>>(i*8)));}
void u64(std::string&b,std::uint64_t v){for(int i=7;i>=0;--i)b.push_back(char(v>>(i*8)));}
bool r16(std::string_view b,std::size_t&p,std::uint16_t&v){if(p+2>b.size())return false;v=(std::uint8_t(b[p])<<8)|std::uint8_t(b[p+1]);p+=2;return true;}
bool r32(std::string_view b,std::size_t&p,std::uint32_t&v){if(p+4>b.size())return false;v=0;for(int i=0;i<4;i++)v=(v<<8)|std::uint8_t(b[p++]);return true;}
bool r64(std::string_view b,std::size_t&p,std::uint64_t&v){if(p+8>b.size())return false;v=0;for(int i=0;i<8;i++)v=(v<<8)|std::uint8_t(b[p++]);return true;}
std::uint32_t crc(std::string_view s){std::uint32_t c=0xffffffff;for(unsigned char x:s){c^=x;for(int k=0;k<8;k++)c=(c>>1)^(0xedb88320U&-(c&1));}return~c;}
std::string payload(const Mutation&m){std::string b;b.push_back(char(m.type));u32(b,m.key.size());b+=m.key;u32(b,m.value.size());b+=m.value;u64(b,m.expiry?std::chrono::duration_cast<std::chrono::milliseconds>(m.expiry->time_since_epoch()).count():0);return b;}
std::string record(std::uint64_t seq,const Mutation&m){auto p=payload(m);std::string b;u32(b,kMagic);u16(b,kVersion);u32(b,p.size());u64(b,seq);b+=p;u32(b,crc(std::string_view(b).substr(4)));return b;}
bool decode_payload(std::string_view b,Mutation&m){std::size_t p=0;if(b.empty())return false;m.type=MutationType(std::uint8_t(b[p++]));std::uint32_t n;if(!r32(b,p,n)||p+n>b.size())return false;m.key=std::string(b.substr(p,n));p+=n;if(!r32(b,p,n)||p+n>b.size())return false;m.value=std::string(b.substr(p,n));p+=n;std::uint64_t ms;if(!r64(b,p,ms)||p!=b.size())return false;if(ms)m.expiry=SystemClock::time_point(std::chrono::milliseconds(ms));return m.type==MutationType::Upsert||m.type==MutationType::Delete;}
void sync_file(const std::filesystem::path&p){int fd=::open(p.c_str(),O_RDONLY);if(fd>=0){::fsync(fd);::close(fd);}}
}
Persistence::Persistence(std::filesystem::path w,std::filesystem::path s,DurabilityMode m):wal_path_(std::move(w)),snapshot_path_(std::move(s)),mode_(m){if(!wal_path_.parent_path().empty())std::filesystem::create_directories(wal_path_.parent_path());open_wal();if(mode_==DurabilityMode::EverySecond)flusher_=std::jthread([this](std::stop_token st){while(!st.stop_requested()){for(int i=0;i<10&&!st.stop_requested();++i)std::this_thread::sleep_for(std::chrono::milliseconds(100));if(!st.stop_requested())flush();}});}
Persistence::~Persistence(){flusher_.request_stop();try{flush();}catch(...){}}
void Persistence::open_wal(){wal_.open(wal_path_,std::ios::binary|std::ios::app);if(!wal_)throw std::runtime_error("cannot open WAL");}
std::uint64_t Persistence::append(const Mutation&m){std::lock_guard lock(mutex_);auto seq=++sequence_;auto bytes=record(seq,m);wal_.write(bytes.data(),bytes.size());if(!wal_)throw std::runtime_error("WAL write failed");if(mode_==DurabilityMode::Always){wal_.flush();sync_file(wal_path_);}return seq;}
void Persistence::flush(){std::lock_guard lock(mutex_);wal_.flush();sync_file(wal_path_);}
void Persistence::recover(IKVStore&store){
  if(std::filesystem::exists(snapshot_path_)){std::ifstream in(snapshot_path_,std::ios::binary);std::uint64_t boundary,count;if(in.read(reinterpret_cast<char*>(&boundary),8)&&in.read(reinterpret_cast<char*>(&count),8)){sequence_=boundary;for(std::uint64_t i=0;i<count;i++){std::uint32_t kn,vn;std::uint64_t expiry,ver;in.read(reinterpret_cast<char*>(&kn),4);std::string k(kn,'\0');in.read(k.data(),kn);in.read(reinterpret_cast<char*>(&vn),4);std::string v(vn,'\0');in.read(v.data(),vn);in.read(reinterpret_cast<char*>(&expiry),8);in.read(reinterpret_cast<char*>(&ver),8);if(!in)throw std::runtime_error("corrupt snapshot");std::optional<SystemClock::time_point> wall;if(expiry)wall=SystemClock::time_point(std::chrono::milliseconds(expiry));if(wall&&*wall<=SystemClock::now())continue;std::optional<SteadyClock::time_point> steady;if(wall)steady=SteadyClock::now()+(*wall-SystemClock::now());store.restore(std::move(k),Entry(std::move(v),ver,steady,wall));}}}
  std::ifstream in(wal_path_,std::ios::binary);while(in){std::array<char,18> h{};in.read(h.data(),h.size());auto got=in.gcount();if(got==0)break;if(got!=static_cast<std::streamsize>(h.size())){std::cerr<<"warning: ignoring torn WAL tail\n";break;}std::string_view hv(h.data(),h.size());std::size_t p=0;std::uint32_t magic,len;std::uint16_t ver;std::uint64_t seq;r32(hv,p,magic);r16(hv,p,ver);r32(hv,p,len);r64(hv,p,seq);if(magic!=kMagic||ver!=kVersion||len>(64U<<20))throw std::runtime_error("corrupt WAL header");std::string body(len+4,'\0');in.read(body.data(),body.size());if(in.gcount()!=static_cast<std::streamsize>(body.size())){std::cerr<<"warning: ignoring torn WAL tail\n";break;}std::string check(h.data()+4,h.size()-4);check+=body.substr(0,len);std::size_t cp=len;std::uint32_t stored;r32(body,cp,stored);if(crc(check)!=stored)throw std::runtime_error("WAL checksum mismatch");if(seq<=sequence_)continue;Mutation m;if(!decode_payload(std::string_view(body).substr(0,len),m))throw std::runtime_error("corrupt WAL payload");sequence_=seq;if(m.type==MutationType::Delete){std::array<std::string,1> keys{m.key};store.erase(keys);}else{if(m.expiry&&*m.expiry<=SystemClock::now())continue;std::optional<SteadyClock::time_point> steady;if(m.expiry)steady=SteadyClock::now()+(*m.expiry-SystemClock::now());store.restore(m.key,Entry(m.value,seq,steady,m.expiry));}}
}
void Persistence::snapshot(IKVStore&store){std::lock_guard lock(mutex_);auto boundary=sequence_.load();auto entries=store.snapshot();auto tmp=snapshot_path_;tmp+=".tmp";std::ofstream out(tmp,std::ios::binary|std::ios::trunc);std::uint64_t count=entries.size();out.write(reinterpret_cast<const char*>(&boundary),8);out.write(reinterpret_cast<const char*>(&count),8);for(auto&[k,e]:entries){std::uint32_t kn=k.size(),vn=e.value.size();std::uint64_t expiry=e.wall_expiry?std::chrono::duration_cast<std::chrono::milliseconds>(e.wall_expiry->time_since_epoch()).count():0;out.write(reinterpret_cast<char*>(&kn),4);out.write(k.data(),k.size());out.write(reinterpret_cast<char*>(&vn),4);out.write(e.value.data(),e.value.size());out.write(reinterpret_cast<char*>(&expiry),8);out.write(reinterpret_cast<char*>(&e.version),8);}out.flush();out.close();sync_file(tmp);std::filesystem::rename(tmp,snapshot_path_);}
}
