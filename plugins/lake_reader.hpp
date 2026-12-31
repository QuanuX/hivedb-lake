// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#include <arrow/io/interfaces.h>
#include <hivedb/lake.hpp>

namespace hivedb::lake::detail {
// Use the same opened, pinned file for both passes. Call with empty visitors
// to validate the entire partition before the outer scan delivers any rows.
void read_partition(std::shared_ptr<arrow::io::RandomAccessFile> input, const Partition &part,
                    const TickVisitor &tick, const RecordSnapshot::Visitor &record);
} // namespace hivedb::lake::detail
