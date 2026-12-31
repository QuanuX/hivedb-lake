// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include "../src/columnar/stage.hpp"
#include "lake_internal.hpp"
#include "lake_reader.hpp"
#include <algorithm>
#include <arrow/io/file.h>
#include <blake3.h>
#include <charconv>
#include <chrono>
#include <hivedb/closed_snapshot.hpp>
#include <sys/file.h>
#include <sys/stat.h>
#include <thread>
#include <time.h>
#include <unordered_set>
#include <utility>

#ifdef HIVEDB_LAKE_FAULT_TEST
namespace hivedb::testing {
void lake_step(std::string_view);
}
#endif

namespace hivedb::lake {
namespace {
namespace fs = std::filesystem;
using U = std::uint64_t;
using Path = fs::path;
using File = std::shared_ptr<arrow::io::ReadableFile>;
constexpr U max_versions = 1'000'000;
constexpr int directory_flags = O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW;
constexpr int file_flags = O_RDONLY | O_NONBLOCK | O_CLOEXEC | O_NOFOLLOW;
constexpr std::string_view tag = "HIVEDB-LAKE/1\n";

void require(bool ok, Errc code, const char *why) {
  if (!ok)
    throw Error(code, why);
}

struct Identity {
  dev_t device;
  ino_t inode;
  U bytes;
  time_t modified, changed;
  long modified_ns, changed_ns;
  bool operator==(const Identity &) const = default;
};

Identity identity(int fd) {
  struct stat s{};
  require(!::fstat(fd, &s) && S_ISREG(s.st_mode) && s.st_nlink == 1 && s.st_size > 0, Errc::corrupt,
          "expected an immutable regular lake file");
#ifdef __APPLE__
  const auto m = s.st_mtimespec, c = s.st_ctimespec;
#else
  const auto m = s.st_mtim, c = s.st_ctim;
#endif
  return {s.st_dev, s.st_ino, static_cast<U>(s.st_size), m.tv_sec, c.tv_sec, m.tv_nsec, c.tv_nsec};
}

// On Linux consecutive writes can share a coarse clock tick, even if mtime
// is later restored. Only seed reuse from bytes read AFTER that tick has
// passed. Fall back to a fresh hash if the local clock cannot establish this.
bool settled(const Identity &stamp) {
#ifdef __linux__
  constexpr auto clock = CLOCK_REALTIME_COARSE;
#elif defined(__APPLE__)
  constexpr auto clock = CLOCK_REALTIME;
#else
  (void)stamp;
  return false;
#endif
#if defined(__linux__) || defined(__APPLE__)
  using namespace std::chrono;
  const auto deadline = steady_clock::now() + milliseconds(20);
  for (;;) {
    timespec now{};
    if (::clock_gettime(clock, &now))
      return false;
    if (now.tv_sec > stamp.changed ||
        (now.tv_sec == stamp.changed && now.tv_nsec > stamp.changed_ns))
      return true;
    if (steady_clock::now() >= deadline)
      return false;
    std::this_thread::sleep_for(microseconds(200));
  }
#endif
}

struct Memo {
  Identity file{};
  Digest payload{}, manifest{};
  bool reusable{};
};
struct Cache {
  Stats stats;
  std::vector<Memo> entries;
  std::vector<Digest> manifests;
};

struct Handle {
  int fd;
  explicit Handle(int n) : fd(n) { require(n >= 0, Errc::io, "cannot open lake object"); }
  Handle(const Handle &) = delete;
  Handle &operator=(const Handle &) = delete;
  ~Handle() {
    if (fd >= 0)
      ::close(fd);
  }
  void sync(Errc error = Errc::io) const {
    while (::fsync(fd))
      if (errno != EINTR)
        throw Error(error, "lake sync failed");
  }
  U length() const { return identity(fd).bytes; }
  void read(std::span<char> bytes, U at) const {
    while (!bytes.empty()) {
      const auto n = ::pread(fd, bytes.data(), bytes.size(), static_cast<off_t>(at));
      if (n < 0 && errno == EINTR)
        continue;
      require(n > 0, Errc::io, "short lake read");
      bytes = bytes.subspan(static_cast<std::size_t>(n));
      at += static_cast<U>(n);
    }
  }
};

struct Hash {
  blake3_hasher state;
  Hash() { blake3_hasher_init(&state); }
  void add(std::string_view bytes) {
    if (!bytes.empty())
      blake3_hasher_update(&state, bytes.data(), bytes.size());
  }
  Digest finish() const {
    Digest result;
    blake3_hasher_finalize(&state, result.data(), result.size());
    return result;
  }
};
Digest digest(std::string_view s) {
  Hash h;
  h.add(s);
  return h.finish();
}

// Compare the logical values on export and on a lost-reply retry without
// keeping a second full capture in memory. This is not a native receipt.
struct Values : Hash {
  void word(U value) {
    std::array<std::uint8_t, 8> b{};
    for (auto &byte : b) {
      byte = static_cast<std::uint8_t>(value);
      value >>= 8;
    }
    blake3_hasher_update(&state, b.data(), b.size());
  }
  void tick(const Row &row) {
    word(row.arrival_seq);
    word(row.ingress_ns);
    word(row.exchange_ns);
    word(row.value);
  }
  void record(U seq, const Record &row) {
    word(seq);
    word(static_cast<U>(row.kind));
    word(row.ingress_ns);
    word(row.exchange_ns.has_value());
    word(row.exchange_ns.value_or(0));
    word(row.payload.size());
    add(row.payload);
  }
};

struct Entry {
  U version;
  Digest parent;
  Partition part;
};

std::string encode(const Entry &e) {
  const auto &p = e.part;
  std::string bytes(tag);
  auto put = [&](std::string_view key, const std::string &value) {
    bytes.append(key).append("=").append(value).append("\n");
  };
  put("version", std::to_string(e.version));
  put("parent", hex(e.parent));
  put("schema", p.kind == Capture::ticks ? "ticks/1" : "records/1");
  put("source", "D02");
  put("stream", std::to_string(p.stream));
  put("epoch", std::to_string(p.epoch));
  put("file_id", std::to_string(p.file_id));
  put("generation", std::to_string(p.generation));
  put("root", hex(p.root));
  put("first", std::to_string(p.first));
  put("last", std::to_string(p.last));
  put("rows", std::to_string(p.rows));
  put("bytes", std::to_string(p.bytes));
  put("blake3", hex(p.digest));
  return bytes;
}

Entry decode_entry(std::string_view bytes) {
  auto rest = bytes;
  require(rest.starts_with(tag), Errc::unsupported_feature, "unsupported lake manifest");
  rest.remove_prefix(tag.size());
  auto field = [&](std::string_view key) {
    const auto end = rest.find('\n');
    require(end != rest.npos && end > key.size() + 1 && rest.starts_with(key) &&
                rest[key.size()] == '=',
            Errc::corrupt, "invalid manifest field");
    auto result = rest.substr(key.size() + 1, end - key.size() - 1);
    rest.remove_prefix(end + 1);
    return result;
  };
  auto number = [&](std::string_view key) {
    const auto s = field(key);
    U value{};
    const auto result = std::from_chars(s.data(), s.data() + s.size(), value);
    require(result.ec == std::errc{} && result.ptr == s.data() + s.size() && value, Errc::corrupt,
            "invalid manifest integer");
    return value;
  };
  Entry e{number("version"), parse_digest(field("parent")), {}};
  auto &p = e.part;
  const auto schema = field("schema");
  require((schema == "ticks/1" || schema == "records/1") && field("source") == "D02",
          Errc::unsupported_feature, "unsupported lake projection");
  p.kind = schema == "ticks/1" ? Capture::ticks : Capture::records;
  p.stream = number("stream");
  p.epoch = number("epoch");
  p.file_id = number("file_id");
  p.generation = number("generation");
  p.root = parse_digest(field("root"));
  p.first = number("first");
  p.last = number("last");
  p.rows = number("rows");
  p.bytes = number("bytes");
  p.digest = parse_digest(field("blake3"));
  require(rest.empty() && encode(e) == bytes, Errc::corrupt, "noncanonical lake manifest");
  require(p.generation <= Limits{}.max_generations && p.first <= p.last &&
              p.last - p.first == p.rows - 1 && p.bytes <= INT64_MAX &&
              p.rows <= (p.kind == Capture::ticks ? Limits{}.max_rows
                                                  : Limits{}.max_generations * max_batch_rows),
          Errc::corrupt, "invalid lake partition bounds");
  return e;
}

std::string manifest(int dir) {
  Handle file(::openat(dir, "manifest", file_flags));
  const U size = file.length();
  require(size <= 1024, Errc::capacity, "oversized lake manifest");
  std::string text(static_cast<std::size_t>(size), '\0');
  file.read(text, 0);
  return text;
}

void write_manifest(int dir, std::string_view bytes) {
  Handle file(
      ::openat(dir, "manifest", O_CREAT | O_EXCL | O_WRONLY | O_NOFOLLOW | O_CLOEXEC, 0600));
  while (!bytes.empty()) {
    const auto n = ::write(file.fd, bytes.data(), bytes.size());
    if (n < 0 && errno == EINTR)
      continue;
    require(n > 0, Errc::io, "manifest write failed");
    bytes.remove_prefix(static_cast<std::size_t>(n));
  }
  file.sync();
}

void follows(const Partition *previous, const Partition &p) {
  if (previous)
    require(previous->kind == p.kind && previous->stream == p.stream &&
                previous->epoch <= p.epoch && previous->last != UINT64_MAX &&
                p.first == previous->last + 1,
            Errc::conflict, "discontinuous lake partition");
  else
    require(p.first == 1, Errc::conflict, "first partition must start at one");
}

// The caller selects the exact head. Authenticate backwards before using
// any manifest fields. Paths are derived from ordinals, never from input bytes.
template <class Read>
Catalog assemble(Pin pin, Read read, Cache *cache = nullptr, U retained = 0,
                 Session *local = nullptr, detail::ManifestCache *remote = nullptr) {
  require(pin.version && pin.version <= max_versions, Errc::invalid_input, "invalid lake version");
  require(retained < pin.version && (!retained || local || remote) &&
              (!remote || (!local && remote->file_ids.size() == retained)),
          Errc::invalid_input, "invalid lake prefix");
  Catalog result{pin, {}};
  if (cache)
    cache->manifests.resize(static_cast<std::size_t>(pin.version));
  // A retained remote index already holds the complete authenticated prefix.
  // Inserting each new ID also checks uniqueness across the join.
  std::unordered_set<U> fresh;
  auto &ids = remote ? remote->file_ids : fresh;
  for (auto v = pin.version; v > retained; --v) {
    const auto bytes = read(v);
    require(digest(bytes) == pin.digest, Errc::stale_head, "manifest differs from independent pin");
    const auto entry = decode_entry(bytes);
    require(entry.version == v && ids.insert(entry.part.file_id).second, Errc::corrupt,
            "invalid partition version or duplicate file ID");
    if (!result.partitions.empty())
      follows(&entry.part, result.partitions.back());
    if (cache)
      cache->manifests[static_cast<std::size_t>(v - 1)] = pin.digest;
    result.partitions.push_back(entry.part);
    pin.digest = entry.parent;
  }
  std::reverse(result.partitions.begin(), result.partitions.end());
  if (retained) {
    // The oldest downloaded manifest authenticates the *exact* existing
    // head. Check continuity and uniqueness across the join too.
    const Pin parent{retained, pin.digest};
    auto prior = remote ? std::move(remote->catalog) : local->verify(parent);
    require(prior.pin == parent && prior.partitions.size() == retained, Errc::stale_head,
            "retained catalog differs from required parent");
    follows(&prior.partitions.back(), result.partitions.front());
    if (!remote) {
      for (const auto &part : prior.partitions)
        require(!ids.contains(part.file_id), Errc::corrupt,
                "repeated file ID across lake rotation");
    }
    prior.partitions.insert(prior.partitions.end(), result.partitions.begin(),
                            result.partitions.end());
    prior.pin = result.pin;
    return prior;
  }
  require(pin.digest == Digest{}, Errc::corrupt, "unexpected genesis parent");
  follows(nullptr, result.partitions.front());
  return result;
}

Catalog history(int dir, Pin pin, Cache *cache = nullptr) {
  return assemble(
      pin,
      [&](U v) {
        Handle segment(::openat(dir, std::to_string(v).c_str(), directory_flags));
        return manifest(segment.fd);
      },
      cache);
}

Digest file_digest(const Handle &file, U length, Stats *stats = nullptr) {
  std::array<char, 65536> buffer;
  Hash h;
  for (U offset = 0; offset < length;) {
    auto n = static_cast<std::size_t>(std::min<U>(buffer.size(), length - offset));
    file.read(std::span(buffer).first(n), offset);
    h.add({buffer.data(), n});
    if (stats)
      stats->hashed_bytes += n;
    offset += n;
  }
  if (stats)
    ++stats->hashed_files;
  require(file.length() == length, Errc::corrupt, "lake partition changed while hashing");
  return h.finish();
}

File arrow_file(Handle &file) {
  // Arrow takes ownership. Hashing used pread so the file offset is still zero.
  auto input = arrow::io::ReadableFile::Open(std::exchange(file.fd, -1));
  if (!input.ok())
    throw Error(Errc::io, input.status().ToString());
  return std::move(input).ValueUnsafe();
}

void check_object(int dir, const Partition &part, bool decode, const TickVisitor &ticks = {},
                  const RecordSnapshot::Visitor &records = {}) {
  Handle payload(::openat(dir, "part.parquet", file_flags));
  require(payload.length() == part.bytes && file_digest(payload, part.bytes) == part.digest,
          Errc::corrupt, "Parquet partition differs from manifest");
  if (decode)
    detail::read_partition(arrow_file(payload), part, ticks, records);
}

void walk(int root, const Catalog &catalog, Range range, bool decode, const TickVisitor &ticks = {},
          const RecordSnapshot::Visitor &records = {}) {
  auto index = detail::first_partition(catalog, range);
  while (index < catalog.partitions.size()) {
    const auto &part = catalog.partitions[index++];
    if (part.first > range.last)
      break;
    Handle dir(::openat(root, std::to_string(index).c_str(), directory_flags));
    check_object(dir.fd, part, decode, ticks, records);
  }
}

int open_root(const Path &root) {
  require(!root.empty() && root.native().find('\0') == std::string::npos, Errc::invalid_input,
          "invalid lake root");
  return ::open(root.c_str(), directory_flags);
}

OpenOptions options(const Source &s) {
  OpenOptions opts;
  opts.expected_file_id = s.file_id;
  opts.expected_root = s.root;
  return opts;
}

Partition inspect(const Source &s, Values &values) {
  require(s.first && s.file_id && (s.kind == Capture::records || s.kind == Capture::ticks),
          Errc::invalid_input, "expected a pinned D02 capture");
  const auto opts = options(s);
  const auto snapshot = plugins::open_closed_snapshot(
      s.kind == Capture::ticks ? s.path : s.path / "manifest.hive", opts);
  require(snapshot.version() == 2 && snapshot.generation(), Errc::invalid_input,
          "expected a nonempty D02 capture");
  Partition p{s.kind,    snapshot.stream(),     snapshot.epoch(),
              s.file_id, snapshot.generation(), s.first};
  p.root = s.root;
  if (s.kind == Capture::ticks) {
    p.rows = snapshot.rows().size();
    for (const auto &row : snapshot.rows())
      values.tick(row);
  } else {
    RecordSnapshot records(s.path, opts);
    p.rows = records.size();
    records.scan([&](U seq, const Record &record) { values.record(seq, record); });
  }
  require(p.rows && p.rows - 1 <= UINT64_MAX - s.first, Errc::capacity, "invalid global coverage");
  p.last = s.first + p.rows - 1;
  return p;
}

// Reconstruct every projected value from the actual serialized bytes before
// publishing, including binary FIX fields, positions and missing timestamps.
Memo verify_payload(Handle &payload, const Partition &part, Cache *cache,
                    const Digest *expected = nullptr, bool fresh = false) {
  Memo result{};
  result.file = identity(payload.fd);
  require(result.file.bytes == part.bytes, Errc::corrupt, "lake payload size changed");
  result.reusable = cache && settled(result.file);
  result.payload = file_digest(payload, part.bytes, cache ? &cache->stats : nullptr);
  require(fresh || result.payload == part.digest, Errc::corrupt, "lake payload digest changed");
  auto input = arrow_file(payload);
  if (expected) {
    Values observed;
    detail::read_partition(
        input, part, [&](U, const Row &row) { observed.tick(row); },
        [&](U global, const Record &r) { observed.record(global - part.first + 1, r); });
    require(observed.finish() == *expected, Errc::corrupt,
            "Parquet values differ from pinned source");
  } else {
    detail::read_partition(input, part, {}, {});
  }
  require(identity(input->file_descriptor()) == result.file, Errc::corrupt,
          "lake payload changed during validation");
  return result;
}

void verify_history(int root, const Catalog &catalog, Cache &cache) {
  if (cache.entries.size() < catalog.partitions.size())
    cache.entries.resize(catalog.partitions.size());
  for (std::size_t i = 0; i < catalog.partitions.size(); ++i) {
    const auto &part = catalog.partitions[i];
    auto &memo = cache.entries[i];
    Handle dir(::openat(root, std::to_string(i + 1).c_str(), directory_flags));
    Handle file(::openat(dir.fd, "part.parquet", file_flags));
    if (memo.reusable && memo.manifest == cache.manifests[i] && memo.payload == part.digest &&
        memo.file == identity(file.fd)) {
      ++cache.stats.reused_files;
      continue;
    }
    memo = verify_payload(file, part, &cache);
    memo.manifest = cache.manifests[i];
  }
}

Pin remember(Pin pin, Memo memo, Cache *cache) {
  if (cache) {
    memo.manifest = pin.digest;
    cache->entries[static_cast<std::size_t>(pin.version - 1)] = memo;
  }
  return pin;
}

Pin retry(int root, Entry e, const Digest &values, Cache *cache) {
  Handle dir(::openat(root, std::to_string(e.version).c_str(), directory_flags));
  const auto bytes = manifest(dir.fd);
  const auto stored = decode_entry(bytes);
  Handle payload(::openat(dir.fd, "part.parquet", file_flags));
  e.part.bytes = payload.length();
  require(e.part.bytes == stored.part.bytes, Errc::corrupt, "changed lake object size");
  e.part.digest = stored.part.digest;
  require(encode(e) == bytes, Errc::conflict, "version already occupied by another publication");
  // A lost reply is always reconciled against the actual source values.
  const auto checked = verify_payload(payload, e.part, cache, &values);
  dir.sync(Errc::outcome_unknown);
  return remember({e.version, digest(bytes)}, checked, cache);
}

Pin publish_checked(const Path &root, const Source &source, Pin parent, Cache *cache) {
  require(parent.version < max_versions, Errc::capacity, "rotate lake catalogue");
  require(parent.version || parent.digest == Digest{}, Errc::invalid_input, "invalid empty parent");
  Handle base(open_root(root));
  while (::flock(base.fd, LOCK_EX | LOCK_NB) != 0)
    if (errno != EINTR)
      throw Error(errno == EWOULDBLOCK ? Errc::busy : Errc::io, "cannot lock lake publisher");
  Catalog previous;
  if (parent.version)
    previous = history(base.fd, parent, cache);
  Values values;
  Entry entry{parent.version + 1, parent.digest, inspect(source, values)};
  auto &part = entry.part;
  follows(previous.partitions.empty() ? nullptr : &previous.partitions.back(), part);
  for (const auto &p : previous.partitions)
    require(part.file_id != p.file_id, Errc::conflict, "duplicate source file ID");
  if (cache) {
    verify_history(base.fd, previous, *cache);
    // Allocate the next slot before changing the filesystem.
    if (cache->entries.size() < entry.version)
      cache->entries.resize(static_cast<std::size_t>(entry.version));
  } else {
    walk(base.fd, previous, {}, false);
  }

  const auto name = std::to_string(entry.version);
  struct stat existing{};
  if (!::fstatat(base.fd, name.c_str(), &existing, AT_SYMLINK_NOFOLLOW)) {
    const Pin pin = retry(base.fd, entry, values.finish(), cache);
    base.sync(Errc::outcome_unknown);
    return pin;
  }
  require(errno == ENOENT, Errc::io, "cannot inspect lake destination");

  // A missing version below an existing descendant is damage. Never fill
  // that hole with a new source, even if the caller has an older valid pin.
  for (const auto &item : fs::directory_iterator(root)) {
    const auto leaf = item.path().filename().string();
    if (leaf.find_first_not_of("0123456789") != std::string::npos)
      continue;
    U number{};
    const auto parsed = std::from_chars(leaf.data(), leaf.data() + leaf.size(), number);
    require(parsed.ec == std::errc{} && number < entry.version && leaf == std::to_string(number) &&
                number,
            Errc::conflict, "invalid or missing lake version");
  }

  columnar::detail::Stage stage(root / name);
  require(!::mkdir(stage.path().c_str(), 0700), Errc::io, "cannot create partition stage");
  Handle dir(::open(stage.path().c_str(), directory_flags));
  const auto rows = columnar::export_parquet(part.kind, source.path, stage.path() / "part.parquet",
                                             options(source));
  require(rows == part.rows, Errc::corrupt, "export count mismatch");
#ifdef HIVEDB_LAKE_FAULT_TEST
  testing::lake_step("exported");
#endif
  Handle payload(::openat(dir.fd, "part.parquet", file_flags));
  part.bytes = payload.length();
  const auto expected = values.finish();
  const auto checked = verify_payload(payload, part, cache, &expected, true);
  part.digest = checked.payload;
  const auto bytes = encode(entry);
  write_manifest(dir.fd, bytes);
  require(manifest(dir.fd) == bytes, Errc::corrupt, "manifest readback failed");
  dir.sync();
#ifdef HIVEDB_LAKE_FAULT_TEST
  testing::lake_step("prepared");
#endif
  // The manifest and its partition only become visible together. Stage
  // renames exclusively and syncs the parent before acknowledging a pin.
  stage.publish();
#ifdef HIVEDB_LAKE_FAULT_TEST
  testing::lake_step("published");
#endif
  return remember({entry.version, digest(bytes)}, checked, cache);
}
} // namespace

namespace {
auto staged_reader(const detail::StageManifest &stage) {
  return [&stage](U v) {
    Handle dir(open_root(stage(v)));
    return manifest(dir.fd);
  };
}
} // namespace

Catalog detail::inspect_extension(Pin pin, const StageManifest &stage, U retained, Session *local) {
  return assemble(pin, staged_reader(stage), nullptr, retained, local);
}

Catalog detail::inspect_extension(Pin pin, const StageManifest &stage, ManifestCache &prior) {
  return assemble(pin, staged_reader(stage), nullptr, prior.catalog.pin.version, nullptr, &prior);
}

std::size_t detail::first_partition(const Catalog &catalog, Range range) {
  const auto &parts = catalog.partitions;
  return static_cast<std::size_t>(
      std::lower_bound(parts.begin(), parts.end(), range.first,
                       [](const Partition &p, U first) { return p.last < first; }) -
      parts.begin());
}

// A sparse offline view needs complete manifests. Canonical encoding is
// enforced during decoding, so a cached Catalog suffices to recreate them.
void detail::restore_prefix(const Path &root, const Catalog &catalog, U count) {
  require(count < catalog.pin.version, Errc::invalid_input, "missing fresh manifest");
  Digest parent{};
  for (U v = 1; v <= count; ++v) {
    const auto path = root / std::to_string(v);
    require(!::mkdir(path.c_str(), 0700), Errc::io, "cannot create cached manifest directory");
    Handle dir(open_root(path));
    const auto bytes = encode({v, parent, catalog.partitions[v - 1]});
    write_manifest(dir.fd, bytes);
    parent = digest(bytes);
  }
  Handle next(open_root(root / std::to_string(count + 1)));
  require(decode_entry(manifest(next.fd)).parent == parent, Errc::corrupt,
          "reconstructed history does not match downloaded suffix");
}

void detail::verify_staged(const Path &path, const Partition &part) {
  Handle dir(open_root(path));
  check_object(dir.fd, part, true);
}

struct Session::Impl {
  Path root;
  Cache cache;
  pid_t owner = ::getpid();

  template <class Operation> auto run(Operation op) {
    cache.stats = {};
    require(owner == ::getpid(), Errc::invalid_input, "cannot reuse lake session after fork");
    try {
      return op(cache);
    } catch (...) {
      cache.entries.clear();
      throw;
    }
  }
};

Session::Session(const Path &root) : impl_(std::make_unique<Impl>()) {
  Handle dir(open_root(root));
  impl_->root = fs::absolute(root);
}
Session::~Session() = default;
Stats Session::stats() const { return impl_->cache.stats; }
void Session::reset() { impl_->cache = {}; }

Catalog Session::verify(Pin pin) {
  return impl_->run([&](Cache &cache) {
    Handle dir(open_root(impl_->root));
    auto result = history(dir.fd, pin, &cache);
    verify_history(dir.fd, result, cache);
    return result;
  });
}

Pin Session::publish(const Source &source, Pin parent) {
  return impl_->run(
      [&](Cache &cache) { return publish_checked(impl_->root, source, parent, &cache); });
}

Pin publish(const Path &root, const Source &source, Pin parent) {
  return publish_checked(root, source, parent, nullptr);
}

Catalog verify(const Path &root, Pin pin) {
  Handle dir(open_root(root));
  auto result = history(dir.fd, pin);
  walk(dir.fd, result, {}, true);
  return result;
}

std::optional<TickMatch> as_of(const Path &root, Pin pin, std::int64_t exchange_ns, U known_through,
                               AsOfOptions options) {
  Handle dir(open_root(root));
  const auto catalog = history(dir.fd, pin);
  require(catalog.partitions.front().kind == Capture::ticks, Errc::invalid_input,
          "as-of requires a tick lake");
  const auto last = catalog.partitions.back().last;
  if (options.strict && known_through > last)
    throw Error(Errc::stale_head,
                "insufficient coverage: pinned lake ends at arrival " + std::to_string(last));
  if (!known_through)
    return std::nullopt;

  // Keep just the winning tick. No row escapes until every selected object
  // has been hashed and decoded, so a separate preflight hash is unnecessary.
  U global = 0;
  Row best{};
  walk(dir.fd, catalog, {1, known_through}, true, [&](U seq, const Row &row) {
    if (seq <= known_through && row.exchange_ns <= exchange_ns &&
        (!global || std::pair{row.exchange_ns, seq} > std::pair{best.exchange_ns, global})) {
      global = seq;
      best = row;
    }
  });
  // Unsigned subtraction also covers the full signed timestamp span.
  if (!global ||
      (options.max_age_ns &&
       static_cast<U>(exchange_ns) - static_cast<U>(best.exchange_ns) > *options.max_age_ns))
    return std::nullopt;
  const auto index = detail::first_partition(catalog, {global, global});
  return TickMatch{global, best, catalog.partitions.at(index)};
}

namespace {
void scan_catalog(int dir, const Catalog &catalog, Range range, const TickVisitor &ticks,
                  const RecordSnapshot::Visitor &records) {
  const bool is_tick = catalog.partitions.front().kind == Capture::ticks;
  require(is_tick ? bool(ticks) : bool(records), Errc::invalid_input, "wrong lake projection");
  // Reject a missing or substituted selected object before exposing any
  // prefix. Hash again on the very same descriptor used for decoding.
  walk(dir, catalog, range, false);
  const auto filtered = [&](const auto &visit) {
    return [&visit, range](U seq, const auto &row) {
      if (seq >= range.first && seq <= range.last)
        visit(seq, row);
    };
  };
  if (is_tick)
    walk(dir, catalog, range, true, filtered(ticks));
  else
    walk(dir, catalog, range, true, {}, filtered(records));
}

void scan(const Path &root, Pin pin, Range range, const TickVisitor &ticks,
          const RecordSnapshot::Visitor &records) {
  require(range.first && range.first <= range.last, Errc::invalid_input, "invalid arrival range");
  Handle dir(open_root(root));
  scan_catalog(dir.fd, history(dir.fd, pin), range, ticks, records);
}
} // namespace

void detail::scan_staged(const Path &root, const Catalog &catalog, Range range,
                         const TickVisitor &ticks, const RecordSnapshot::Visitor &records) {
  Handle dir(open_root(root));
  scan_catalog(dir.fd, catalog, range, ticks, records);
}

void scan_ticks(const Path &root, Pin pin, const TickVisitor &visit, Range range) {
  require(bool(visit), Errc::invalid_input, "missing tick visitor");
  scan(root, pin, range, visit, {});
}
void scan_records(const Path &root, Pin pin, const RecordSnapshot::Visitor &visit, Range range) {
  require(bool(visit), Errc::invalid_input, "missing record visitor");
  scan(root, pin, range, {}, visit);
}
} // namespace hivedb::lake
