#include "fluxcache/protocol.hpp"
#include <charconv>

namespace fluxcache {
namespace {
std::optional<std::pair<std::string_view, std::size_t>> line(
    std::string_view input, std::size_t position) {
  const auto end = input.find("\r\n", position);
  if (end == std::string_view::npos) return {};
  return std::pair{input.substr(position, end - position), end + 2};
}

bool number(std::string_view input, std::int64_t& output) {
  const auto [position, error] =
      std::from_chars(input.data(), input.data() + input.size(), output);
  return error == std::errc{} && position == input.data() + input.size();
}

ParseResult incomplete() {
  return {ParseStatus::Incomplete, {}, 0, {}};
}
}
ParseResult parse_request(std::string_view input, std::size_t max_frame) {
  if (input.size() > max_frame)
    return {ParseStatus::Error, {}, 0, "frame too large"};
  if (input.empty()) return incomplete();
  if (input[0] != '*')
    return {ParseStatus::Error, {}, 0, "expected array"};

  const auto first = line(input, 1);
  if (!first) return incomplete();
  std::int64_t count;
  if (!number(first->first, count) || count < 1 || count > 1024)
    return {ParseStatus::Error, {}, 0, "invalid array length"};

  std::size_t position = first->second;
  std::vector<std::string> args;
  args.reserve(static_cast<std::size_t>(count));
  for (std::int64_t index = 0; index < count; ++index) {
    if (position >= input.size()) return incomplete();
    if (input[position] != '$')
      return {ParseStatus::Error, {}, 0,
              "requests must contain bulk strings"};

    const auto length_line = line(input, position + 1);
    if (!length_line) return incomplete();
    std::int64_t length;
    if (!number(length_line->first, length) || length < 0)
      return {ParseStatus::Error, {}, 0, "invalid bulk length"};
    if (static_cast<std::uint64_t>(length) > max_frame)
      return {ParseStatus::Error, {}, 0, "bulk string too large"};

    position = length_line->second;
    const auto size = static_cast<std::size_t>(length);
    if (position + size + 2 > input.size()) return incomplete();
    if (input.substr(position + size, 2) != "\r\n")
      return {ParseStatus::Error, {}, 0, "invalid bulk terminator"};
    args.emplace_back(input.substr(position, size));
    position += size + 2;
  }

  if (position > max_frame)
    return {ParseStatus::Error, {}, 0, "frame too large"};
  return {ParseStatus::Complete, std::move(args), position, {}};
}
std::string simple(std::string_view s){return "+"+std::string(s)+"\r\n";}
std::string error(std::string_view s){return "-"+std::string(s)+"\r\n";}
std::string integer(std::int64_t n){return ":"+std::to_string(n)+"\r\n";}
std::string bulk(std::string_view s){return "$"+std::to_string(s.size())+"\r\n"+std::string(s)+"\r\n";}
std::string null_bulk(){return "$-1\r\n";}
}
