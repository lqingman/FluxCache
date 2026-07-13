#include "fluxcache/protocol.hpp"
#include <charconv>

namespace fluxcache {
namespace {
std::optional<std::pair<std::string_view,std::size_t>> line(std::string_view s,std::size_t p){auto e=s.find("\r\n",p);if(e==std::string_view::npos)return{};return std::pair{s.substr(p,e-p),e+2};}
bool number(std::string_view s,std::int64_t& out){auto [p,ec]=std::from_chars(s.data(),s.data()+s.size(),out);return ec==std::errc{}&&p==s.data()+s.size();}
}
ParseResult parse_request(std::string_view in,std::size_t max){if(in.size()>max)return{ParseStatus::Error,{},0,"frame too large"};if(in.empty())return{ParseStatus::Incomplete,{}};if(in[0]!='*')return{ParseStatus::Error,{},0,"expected array"};auto first=line(in,1);if(!first)return{ParseStatus::Incomplete,{}};std::int64_t count;if(!number(first->first,count)||count<1||count>1024)return{ParseStatus::Error,{},0,"invalid array length"};std::size_t pos=first->second;std::vector<std::string> args;args.reserve(static_cast<std::size_t>(count));for(std::int64_t i=0;i<count;i++){if(pos>=in.size())return{ParseStatus::Incomplete,{}};if(in[pos]!='$')return{ParseStatus::Error,{},0,"requests must contain bulk strings"};auto l=line(in,pos+1);if(!l)return{ParseStatus::Incomplete,{}};std::int64_t n;if(!number(l->first,n)||n<0)return{ParseStatus::Error,{},0,"invalid bulk length"};if(static_cast<std::uint64_t>(n)>max)return{ParseStatus::Error,{},0,"bulk string too large"};pos=l->second;if(pos+static_cast<std::size_t>(n)+2>in.size())return{ParseStatus::Incomplete,{}};if(in.substr(pos+static_cast<std::size_t>(n),2)!="\r\n")return{ParseStatus::Error,{},0,"invalid bulk terminator"};args.emplace_back(in.substr(pos,static_cast<std::size_t>(n)));pos+=static_cast<std::size_t>(n)+2;}if(pos>max)return{ParseStatus::Error,{},0,"frame too large"};return{ParseStatus::Complete,std::move(args),pos,{}};}
std::string simple(std::string_view s){return "+"+std::string(s)+"\r\n";}
std::string error(std::string_view s){return "-"+std::string(s)+"\r\n";}
std::string integer(std::int64_t n){return ":"+std::to_string(n)+"\r\n";}
std::string bulk(std::string_view s){return "$"+std::to_string(s.size())+"\r\n"+std::string(s)+"\r\n";}
std::string null_bulk(){return "$-1\r\n";}
}
