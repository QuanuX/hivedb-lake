// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#include <hivedb/parquet.hpp>
#include <hivedb/records.hpp>
#include <limits>
#include <memory>
#include <optional>

namespace hivedb::lake {
using columnar::Capture;
struct Pin {
  std::uint64_t version{};
  Digest digest{};
  bool operator==(const Pin &) const = default;
};

struct Source {
  Capture kind;
  std::filesystem::path path;
  std::uint64_t first; // independent one-based arrival position in this dataset
  std::uint64_t file_id;
  Digest root;
};

struct Partition {
  Capture kind{};
  std::uint64_t stream{}, epoch{}, file_id{}, generation{}, first{}, last{}, rows{}, bytes{};
  Digest root{}, digest{}; // native D02 root and BLAKE3 of Parquet bytes
  bool operator==(const Partition &) const = default;
};

struct Catalog {
  Pin pin;
  std::vector<Partition> partitions;
};

struct Range {
  std::uint64_t first = 1, last = std::numeric_limits<std::uint64_t>::max(); // inclusive
};

struct AsOfOptions {
  std::optional<std::uint64_t> max_age_ns;
  bool strict{}; // reject a known_through beyond the pinned dataset
};

struct TickMatch {
  std::uint64_t global_seq{};
  Row row{}; // original file-local arrival_seq
  Partition source;
};

// root is an existing, stable, private directory. Pin{} selects the empty
// parent for the first publication only. Keep the returned pin externally.
[[nodiscard]] Pin publish(const std::filesystem::path &root, const Source &source, Pin parent = {});
[[nodiscard]] Catalog verify(const std::filesystem::path &root, Pin pin);

// Select the latest eligible (exchange_ns, global_seq) across rotations.
// Both cutoffs are inclusive. No match returns nullopt. In strict mode an
// uncovered requested arrival throws Errc::stale_head instead.
[[nodiscard]] std::optional<TickMatch> as_of(const std::filesystem::path &root, Pin pin,
                                             std::int64_t exchange_ns, std::uint64_t known_through,
                                             AsOfOptions options = {});

// Payload hashing only, for the most recent operation. Manifests and the
// source capture are checked separately and do not contribute to these totals.
struct Stats {
  std::uint64_t hashed_bytes{}, hashed_files{}, reused_files{};
};

// One owner, one process. Requires a stable private directory of immutable
// objects on a trusted local filesystem. Inode ctime must advance on changes
// with at least the precision of CLOCK_REALTIME_COARSE on Linux or CLOCK_REALTIME
// on macOS, without clock rollback. Elsewhere the session always rehashes.
// Each operation reauthenticates the selected manifest chain and checks open
// payload descriptors. A retry always rehashes and decodes its target. Failure
// or reset drops prior evidence. Use free verify() for a fresh scrub, including
// detection of silent media damage or writes invisible to these timestamps.
class Session {
public:
  explicit Session(const std::filesystem::path &root);
  ~Session();
  Session(const Session &) = delete;
  Session &operator=(const Session &) = delete;
  [[nodiscard]] Catalog verify(Pin pin);
  [[nodiscard]] Pin publish(const Source &source, Pin parent = {});
  [[nodiscard]] Stats stats() const;
  void reset();

private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

// The first callback argument is the dataset-wide arrival. Ticks retain
// their original local arrival_seq. Borrowed record bytes expire on return.
using TickVisitor = std::function<void(std::uint64_t, const Row &)>;
void scan_ticks(const std::filesystem::path &root, Pin pin, const TickVisitor &visit,
                Range range = {});
void scan_records(const std::filesystem::path &root, Pin pin, const RecordSnapshot::Visitor &visit,
                  Range range = {});
} // namespace hivedb::lake
