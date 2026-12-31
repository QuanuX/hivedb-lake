// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include "lake_tsv.hpp"
#include <charconv>
#include <hivedb/lake.hpp>
#include <iostream>

namespace {
using namespace hivedb;
using namespace hivedb::lake;
using namespace std::string_view_literals;
using U = std::uint64_t;
constexpr auto help =
    "hive-lake publish ticks|records DIR SOURCE FIRST FILE_ID ROOT_HEX [VERSION PIN_HEX]\n"
    "hive-lake verify DIR VERSION PIN_HEX\n"
    "hive-lake scan ticks|records DIR VERSION PIN_HEX [FIRST LAST]\n"
    "hive-lake as-of DIR VERSION PIN_HEX EXCHANGE_NS KNOWN_THROUGH [MAX_AGE_NS] [--strict]\n"
    "Strict mode rejects a cutoff beyond the pinned tick dataset.\n"
    "Use a private, existing directory. Ranges are inclusive global arrival positions.\n";

template <class T> T integer(std::string_view text) {
  T value{};
  auto result = std::from_chars(text.data(), text.data() + text.size(), value);
  if (result.ec != std::errc{} || result.ptr != text.data() + text.size())
    throw Error(Errc::invalid_input, "expected a decimal integer");
  return value;
}
U number(std::string_view text) {
  const auto value = integer<U>(text);
  if (!value)
    throw Error(Errc::invalid_input, "expected a positive decimal number");
  return value;
}
Capture kind(std::string_view name) {
  if (name == "ticks")
    return Capture::ticks;
  if (name == "records")
    return Capture::records;
  throw Error(Errc::invalid_input, "expected ticks or records");
}
void print(Pin pin) {
  std::cout << "version=" << pin.version << " pin=" << hex(pin.digest) << '\n';
}
} // namespace

int main(int argc, char **argv) try {
  if (argc == 2 && argv[1] == "--help"sv) {
    std::cout << help;
    return 0;
  }
  if ((argc == 8 || argc == 10) && argv[1] == "publish"sv) {
    const Pin parent = argc == 10 ? Pin{number(argv[8]), parse_digest(argv[9])} : Pin{};
    print(publish(argv[3],
                  {kind(argv[2]), argv[4], number(argv[5]), number(argv[6]), parse_digest(argv[7])},
                  parent));
  } else if (argc == 5 && argv[1] == "verify"sv) {
    const auto catalog = verify(argv[2], {number(argv[3]), parse_digest(argv[4])});
    print(catalog.pin);
    U version = 0;
    for (const auto &p : catalog.partitions)
      std::cout << "partition=" << ++version
                << " kind=" << (p.kind == Capture::ticks ? "ticks" : "records")
                << " stream=" << p.stream << " epoch=" << p.epoch << " file_id=" << p.file_id
                << " generation=" << p.generation << " first=" << p.first << " last=" << p.last
                << " rows=" << p.rows << " bytes=" << p.bytes << " root=" << hex(p.root)
                << " blake3=" << hex(p.digest) << '\n';
  } else if (argc >= 7 && argc <= 9 && argv[1] == "as-of"sv) {
    const Pin pin{number(argv[3]), parse_digest(argv[4])};
    AsOfOptions options;
    options.strict = argv[argc - 1] == "--strict"sv;
    if (argc == 9 && !options.strict)
      throw Error(Errc::invalid_input, "expected --strict after MAX_AGE_NS");
    if (argc == 9 || (argc == 8 && !options.strict))
      options.max_age_ns = integer<U>(argv[7]);
    if (auto match =
            as_of(argv[2], pin, integer<std::int64_t>(argv[5]), integer<U>(argv[6]), options))
      tsv::tick(match->global_seq, match->row);
  } else if ((argc == 6 || argc == 8) && argv[1] == "scan"sv) {
    const auto range = argc == 8 ? Range{number(argv[6]), number(argv[7])} : Range{};
    const Pin pin{number(argv[4]), parse_digest(argv[5])};
    if (kind(argv[2]) == Capture::ticks)
      scan_ticks(argv[3], pin, tsv::tick, range);
    else
      scan_records(argv[3], pin, tsv::record, range);
  } else {
    std::cerr << help;
    return 2;
  }
  return std::cout.flush() ? 0 : 1;
} catch (const std::exception &e) {
  std::cerr << "hive-lake: " << e.what() << '\n';
  return 1;
}
