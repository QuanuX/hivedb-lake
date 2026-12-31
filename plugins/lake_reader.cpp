// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include "lake_reader.hpp"
#include <arrow/memory_pool.h>
#include <arrow/util/key_value_metadata.h>
#include <hivedb/arrow.hpp>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/schema.h>
#include <parquet/file_reader.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace hivedb::lake::detail {
namespace {
using U = std::uint64_t;
using I = std::int64_t;

void require(bool ok, const char *message) {
  if (!ok)
    throw Error(Errc::corrupt, message);
}

void check(const arrow::Status &status) {
  if (!status.ok()) {
    const auto code =
        status.IsOutOfMemory() || status.IsCapacityError() ? Errc::capacity : Errc::corrupt;
    throw Error(code, status.ToString());
  }
}

template <class T> T take(arrow::Result<T> result) {
  check(result.status());
  return std::move(result).ValueUnsafe();
}

// Bound expansions such as a dictionary containing a very large record
// repeated thousands of times. No Arrow arrays escape the single-threaded
// reader, so this pool need only live through this one partition scan.
class ReadPool final : public arrow::MemoryPool {
  arrow::ProxyMemoryPool pool_{arrow::default_memory_pool()};
  I limit_;

public:
  explicit ReadPool(bool ticks)
      : limit_(ticks ? 64LL << 20 : 4LL * static_cast<I>(max_record_batch_bytes)) {}
  arrow::Status Allocate(I size, I alignment, std::uint8_t **out) override {
    if (size < 0 || size > limit_ - bytes_allocated())
      return arrow::Status::CapacityError("lake reader allocation limit");
    return pool_.Allocate(size, alignment, out);
  }
  arrow::Status Reallocate(I previous, I size, I alignment, std::uint8_t **ptr) override {
    if (size < 0 || previous < 0 || size - previous > limit_ - bytes_allocated())
      return arrow::Status::CapacityError("lake reader expansion limit");
    return pool_.Reallocate(previous, size, alignment, ptr);
  }
  void Free(std::uint8_t *ptr, I size, I alignment) override { pool_.Free(ptr, size, alignment); }
  I bytes_allocated() const override { return pool_.bytes_allocated(); }
  I max_memory() const override { return pool_.max_memory(); }
  I total_bytes_allocated() const override { return pool_.total_bytes_allocated(); }
  I num_allocations() const override { return pool_.num_allocations(); }
  std::string backend_name() const override { return pool_.backend_name(); }
};

bool provenance(const std::shared_ptr<const arrow::KeyValueMetadata> &meta, const Partition &part,
                bool footer) {
  require(bool(meta), "missing lake provenance");
  const std::array<std::pair<std::string_view, std::string>, 7> fields{{
      {"hivedb.projection", part.kind == Capture::ticks ? "ticks/1" : "records/1"},
      {"hivedb.stream", std::to_string(part.stream)},
      {"hivedb.epoch", std::to_string(part.epoch)},
      {"hivedb.file_id", std::to_string(part.file_id)},
      {"hivedb.generation", std::to_string(part.generation)},
      {"hivedb.root", hex(part.root)},
      {"hivedb.source_version", "2"},
  }};
  bool embedded = false;
  std::array<bool, fields.size()> found{};
  for (I i = 0; i < meta->size(); ++i) {
    const auto &key = meta->key(i);
    if (key == "ARROW:schema") {
      require(!embedded && !meta->value(i).empty(), "ambiguous embedded lake schema");
      embedded = true;
    }
    if (!key.starts_with("hivedb."))
      continue;
    const auto field = std::ranges::find_if(fields, [&](const auto &f) { return key == f.first; });
    require(field != fields.end(), "unknown lake provenance field");
    auto &seen = found[static_cast<std::size_t>(field - fields.begin())];
    require(!seen && meta->value(i) == field->second, "ambiguous or stale lake provenance");
    seen = true;
  }
  // Some writers carry the provenance in the serialized schema only.
  // The decoded schema is checked independently before reading any batch.
  const auto n = std::ranges::count(found, true);
  require(n == 7 || (footer && !n && embedded), "incomplete lake provenance");
  return embedded;
}

void projection(const arrow::Schema &schema, bool ticks) {
  if (ticks)
    columnar::validate_tick_schema(schema);
  else
    columnar::validate_record_schema(schema);
}

// Check the plain Parquet trailer before Arrow allocates the declared footer.
I footer_offset(arrow::io::RandomAccessFile &input, const Partition &part) {
  const auto size = take(input.GetSize());
  require(size >= 12 && static_cast<U>(size) == part.bytes, "wrong lake partition length");
  std::array<std::uint8_t, 8> end;
  require(take(input.ReadAt(size - 8, 8, end.data())) == 8 &&
              std::string_view(reinterpret_cast<const char *>(end.data() + 4), 4) == "PAR1",
          "invalid lake Parquet trailer");
  const I n = end[0] + (I{end[1]} << 8) + (I{end[2]} << 16) + (I{end[3]} << 24);
  require(n > 0 && n <= size - 12, "invalid lake Parquet footer size");
  if (n > (16 << 20))
    throw Error(Errc::capacity, "lake Parquet footer too large");
  return size - 8 - n;
}

bool preflight(const parquet::FileMetaData &meta, I end, const Partition &part) {
  const bool ticks = part.kind == Capture::ticks;
  const int columns = ticks ? 4 : 5;
  require(meta.num_rows() > 0 && static_cast<U>(meta.num_rows()) == part.rows &&
              meta.num_columns() == columns && meta.num_row_groups() > 0 &&
              static_cast<U>(meta.num_row_groups()) <= 2 * Limits{}.max_generations,
          "invalid lake Parquet dimensions");
  const bool embedded = provenance(meta.key_value_metadata(), part, true);
  U rows = 0;
  bool after_data = false;
  for (int i = 0; i < meta.num_row_groups(); ++i) {
    const auto group = meta.RowGroup(i);
    const auto count = group->num_rows();
    // Arrow 14 can start an empty group on reaching max_row_group_length,
    // including at EOF. Still inspect every column before skipping the group.
    require(group->num_columns() == columns && count >= 0 && (count || after_data) &&
                static_cast<U>(count) <= max_batch_rows,
            "invalid lake row group");
    after_data = count > 0;
    rows += static_cast<U>(count);
    // Allow room for page headers, dictionaries and levels in addition
    // to the original bounded native batch.
    I budget =
        (ticks ? static_cast<I>(32 * max_batch_rows) : static_cast<I>(max_record_batch_bytes)) +
        (8 << 20);
    for (int j = 0; j < columns; ++j) {
      const auto chunk = group->ColumnChunk(j);
      require(chunk->file_path().empty(), "external lake column file");
      const auto data = chunk->data_page_offset();
      const auto start = chunk->has_dictionary_page() ? chunk->dictionary_page_offset() : data;
      const auto size = chunk->total_compressed_size();
      require(chunk->num_values() == count, "invalid lake column count");
      const auto decoded = chunk->total_uncompressed_size();
      if (!count && !size && !decoded)
        continue;
      require(start >= 4 && start <= data && data <= end && size <= end - start &&
                  (count ? size > data - start : size >= data - start),
              "invalid lake column bounds");
      if (decoded <= 0 || decoded > budget)
        throw Error(Errc::capacity, "lake row group exceeds decode limit");
      budget -= decoded;
    }
  }
  require(rows == part.rows, "inconsistent lake row group counts");
  return embedded;
}

template <class Reader> auto group_reader(Reader &reader, int index) {
  const std::vector<int> indices{index};
  if constexpr (requires { reader.GetRecordBatchReader(indices); }) {
    return take(reader.GetRecordBatchReader(indices));
  } else {
    std::unique_ptr<arrow::RecordBatchReader> batches;
    check(reader.GetRecordBatchReader(indices, &batches));
    return batches;
  }
}
} // namespace

void read_partition(std::shared_ptr<arrow::io::RandomAccessFile> input, const Partition &part,
                    const TickVisitor &tick, const RecordSnapshot::Visitor &record) {
  const bool ticks = part.kind == Capture::ticks;
  require(input && (ticks || part.kind == Capture::records) && part.stream && part.epoch &&
              part.file_id && part.generation && part.generation <= Limits{}.max_generations &&
              part.root != Digest{} && part.first && part.first <= part.last &&
              part.last - part.first + 1 == part.rows && part.rows >= part.generation &&
              part.rows <= part.generation * max_batch_rows &&
              (!ticks || part.rows <= Limits{}.max_rows),
          "invalid lake partition");
  const auto end = footer_offset(*input, part);
  ReadPool pool(ticks);
  parquet::ReaderProperties limits(&pool);
  limits.set_page_checksum_verification(true);
  limits.set_thrift_string_size_limit(8 << 20);
  limits.set_thrift_container_size_limit(1 << 16);
  limits.enable_buffered_stream();
  parquet::arrow::FileReaderBuilder builder;
  check(builder.Open(std::move(input), limits));
  const auto meta = builder.raw_reader()->metadata();
  bool embedded;
  try {
    embedded = preflight(*meta, end, part);
  } catch (const parquet::ParquetException &error) {
    throw Error(Errc::corrupt, error.what());
  }
  parquet::ArrowReaderProperties props;
  props.set_pre_buffer(false);
  props.set_use_threads(false);
  props.set_batch_size(max_batch_rows);
  auto reader = take(builder.memory_pool(&pool)->properties(props)->Build());
  // Arrow can prefer file-level keys on the emitted batch schema. Inspect
  // the unmerged original as well so a conflicting identity cannot hide.
  if (embedded) {
    const auto &original = reader->manifest().origin_schema;
    require(bool(original), "invalid embedded lake schema");
    provenance(original->metadata(), part, false);
    projection(*original, ticks);
  }
  U seen = 0;
  for (int i = 0; i < meta->num_row_groups(); ++i) {
    const auto rows = meta->RowGroup(i)->num_rows();
    if (!rows)
      continue;
    auto batches = group_reader(*reader, i);
    const auto schema = batches->schema();
    require(bool(schema), "missing lake schema");
    projection(*schema, ticks);

    const auto limit = seen + static_cast<U>(rows);
    std::size_t remaining = max_record_batch_bytes - 24;
    const auto global = [&](U local) {
      require(local == seen + 1 && seen < limit, "lake arrival discontinuity");
      return part.first + seen++;
    };
    while (auto batch = take(batches->Next())) {
      require(batch->num_rows() > 0 && static_cast<U>(batch->num_rows()) <= limit - seen,
              "unexpected lake batch size");
      if (ticks) {
        for (const auto &row : columnar::from_arrow(*batch)) {
          const auto at = global(row.arrival_seq);
          if (tick)
            tick(at, row);
        }
      } else {
        columnar::for_each_record(*batch, [&](U seq, const Record &r) {
          if (32 + r.payload.size() > remaining)
            throw Error(Errc::capacity, "lake record group exceeds native byte limit");
          remaining -= 32 + r.payload.size();
          const auto at = global(seq);
          if (record)
            record(at, r);
        });
      }
    }
    check(batches->Close());
    require(seen == limit, "incomplete lake row group");
  }
  require(seen == part.rows, "incomplete lake partition");
}
} // namespace hivedb::lake::detail
