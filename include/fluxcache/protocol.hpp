#pragma once
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace fluxcache {
enum class ParseStatus { Complete, Incomplete, Error };
struct ParseResult { ParseStatus status; std::vector<std::string> args; std::size_t consumed{}; std::string error; };
ParseResult parse_request(std::string_view input, std::size_t max_frame = 1U << 20);
std::string simple(std::string_view);
std::string error(std::string_view);
std::string integer(std::int64_t);
std::string bulk(std::string_view);
std::string null_bulk();
}
