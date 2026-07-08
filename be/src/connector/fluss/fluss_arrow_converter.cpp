// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "connector/fluss/fluss_arrow_converter.h"

#include <arrow/array.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>

#include <string>

#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "common/status.h"
#include "runtime/descriptors.h"
#include "types/date_value.h"
#include "types/timestamp_value.h"

namespace starrocks::connector {
namespace {

std::string slot_col_name(const SlotDescriptor& slot) {
    return std::string(slot.col_name());
}

Status append_null(Column* column, const SlotDescriptor& slot) {
    if (!slot.is_nullable()) {
        return Status::InternalError("Non-nullable Fluss column contains NULL: " + slot_col_name(slot));
    }
    if (!column->append_nulls(1)) {
        return Status::InternalError("Failed to append NULL for Fluss column: " + slot_col_name(slot));
    }
    return Status::OK();
}

template <typename ArrowArray, typename ValueFn>
Status append_values(const arrow::Array& array, const SlotDescriptor& slot, Column* column, ValueFn&& value_fn) {
    const auto& typed_array = down_cast<const ArrowArray&>(array);
    for (int64_t row = 0; row < array.length(); ++row) {
        if (array.IsNull(row)) {
            RETURN_IF_ERROR(append_null(column, slot));
            continue;
        }
        column->append_datum(Datum(value_fn(typed_array, row)));
    }
    return Status::OK();
}

Status append_string_values(const arrow::Array& array, const SlotDescriptor& slot, Column* column) {
    if (array.type_id() == arrow::Type::STRING || array.type_id() == arrow::Type::BINARY) {
        const auto& typed_array = down_cast<const arrow::BinaryArray&>(array);
        for (int64_t row = 0; row < array.length(); ++row) {
            if (array.IsNull(row)) {
                RETURN_IF_ERROR(append_null(column, slot));
                continue;
            }
            int32_t len = 0;
            const uint8_t* value = typed_array.GetValue(row, &len);
            column->append_datum(Datum(Slice(reinterpret_cast<const char*>(value), len)));
        }
        return Status::OK();
    }
    if (array.type_id() == arrow::Type::LARGE_STRING || array.type_id() == arrow::Type::LARGE_BINARY) {
        const auto& typed_array = down_cast<const arrow::LargeBinaryArray&>(array);
        for (int64_t row = 0; row < array.length(); ++row) {
            if (array.IsNull(row)) {
                RETURN_IF_ERROR(append_null(column, slot));
                continue;
            }
            int64_t len = 0;
            const uint8_t* value = typed_array.GetValue(row, &len);
            column->append_datum(Datum(Slice(reinterpret_cast<const char*>(value), len)));
        }
        return Status::OK();
    }
    return Status::NotSupported("Arrow type is not a string/binary column: " + array.type()->ToString());
}

Status append_timestamp_values(const arrow::Array& array, const SlotDescriptor& slot, Column* column) {
    const auto& typed_array = down_cast<const arrow::TimestampArray&>(array);
    const auto* type = down_cast<const arrow::TimestampType*>(array.type().get());
    for (int64_t row = 0; row < array.length(); ++row) {
        if (array.IsNull(row)) {
            RETURN_IF_ERROR(append_null(column, slot));
            continue;
        }
        int64_t value = typed_array.Value(row);
        int64_t seconds = 0;
        int64_t micros = 0;
        switch (type->unit()) {
        case arrow::TimeUnit::SECOND:
            seconds = value;
            break;
        case arrow::TimeUnit::MILLI:
            seconds = value / 1000;
            micros = (value % 1000) * 1000;
            break;
        case arrow::TimeUnit::MICRO:
            seconds = value / 1000000;
            micros = value % 1000000;
            break;
        case arrow::TimeUnit::NANO:
            seconds = value / 1000000000;
            micros = (value % 1000000000) / 1000;
            break;
        }
        TimestampValue ts;
        ts.from_unix_second(seconds, micros);
        column->append_datum(Datum(ts));
    }
    return Status::OK();
}

Status append_arrow_column(const arrow::Array& array, const SlotDescriptor& slot, Column* column) {
    switch (slot.type().type) {
    case TYPE_BOOLEAN:
        if (array.type_id() != arrow::Type::BOOL) {
            return Status::NotSupported("Expected Arrow bool for Fluss column: " + slot_col_name(slot));
        }
        return append_values<arrow::BooleanArray>(
                array, slot, column, [](const arrow::BooleanArray& a, int64_t row) { return a.Value(row); });
    case TYPE_TINYINT:
        if (array.type_id() != arrow::Type::INT8) {
            return Status::NotSupported("Expected Arrow int8 for Fluss column: " + slot_col_name(slot));
        }
        return append_values<arrow::Int8Array>(array, slot, column,
                                               [](const arrow::Int8Array& a, int64_t row) { return a.Value(row); });
    case TYPE_SMALLINT:
        if (array.type_id() != arrow::Type::INT16) {
            return Status::NotSupported("Expected Arrow int16 for Fluss column: " + slot_col_name(slot));
        }
        return append_values<arrow::Int16Array>(array, slot, column,
                                                [](const arrow::Int16Array& a, int64_t row) { return a.Value(row); });
    case TYPE_INT:
        if (array.type_id() != arrow::Type::INT32) {
            return Status::NotSupported("Expected Arrow int32 for Fluss column: " + slot_col_name(slot));
        }
        return append_values<arrow::Int32Array>(array, slot, column,
                                                [](const arrow::Int32Array& a, int64_t row) { return a.Value(row); });
    case TYPE_BIGINT:
        if (array.type_id() != arrow::Type::INT64) {
            return Status::NotSupported("Expected Arrow int64 for Fluss column: " + slot_col_name(slot));
        }
        return append_values<arrow::Int64Array>(array, slot, column,
                                                [](const arrow::Int64Array& a, int64_t row) { return a.Value(row); });
    case TYPE_FLOAT:
        if (array.type_id() != arrow::Type::FLOAT) {
            return Status::NotSupported("Expected Arrow float for Fluss column: " + slot_col_name(slot));
        }
        return append_values<arrow::FloatArray>(array, slot, column,
                                                [](const arrow::FloatArray& a, int64_t row) { return a.Value(row); });
    case TYPE_DOUBLE:
        if (array.type_id() != arrow::Type::DOUBLE) {
            return Status::NotSupported("Expected Arrow double for Fluss column: " + slot_col_name(slot));
        }
        return append_values<arrow::DoubleArray>(array, slot, column,
                                                 [](const arrow::DoubleArray& a, int64_t row) { return a.Value(row); });
    case TYPE_CHAR:
    case TYPE_VARCHAR:
    case TYPE_VARBINARY:
        return append_string_values(array, slot, column);
    case TYPE_DATE:
        if (array.type_id() != arrow::Type::DATE32) {
            return Status::NotSupported("Expected Arrow date32 for Fluss column: " + slot_col_name(slot));
        }
        return append_values<arrow::Date32Array>(array, slot, column, [](const arrow::Date32Array& a, int64_t row) {
            return DateValue::from_days_since_unix_epoch(a.Value(row));
        });
    case TYPE_DATETIME:
        if (array.type_id() != arrow::Type::TIMESTAMP) {
            return Status::NotSupported("Expected Arrow timestamp for Fluss column: " + slot_col_name(slot));
        }
        return append_timestamp_values(array, slot, column);
    default:
        return Status::NotSupported("Unsupported Fluss Arrow conversion for StarRocks type: " +
                                    slot.type().debug_string());
    }
}

} // namespace

Status convert_arrow_record_batch_to_chunk(const arrow::RecordBatch& batch, const TupleDescriptor& tuple_desc,
                                           ChunkPtr* chunk) {
    Columns columns;
    std::vector<SlotId> slot_ids;
    for (SlotDescriptor* slot : tuple_desc.slots()) {
        if (!slot->is_materialized()) {
            continue;
        }
        int field_index = batch.schema()->GetFieldIndex(std::string(slot->col_name()));
        if (field_index < 0) {
            return Status::InternalError("Fluss Arrow batch missing projected column: " + slot_col_name(*slot));
        }
        auto column = ColumnHelper::create_column(slot->type(), slot->is_nullable());
        column->reserve(batch.num_rows());
        RETURN_IF_ERROR(append_arrow_column(*batch.column(field_index), *slot, column.get()));
        columns.emplace_back(std::move(column));
        slot_ids.emplace_back(slot->id());
    }

    auto output = std::make_shared<Chunk>();
    for (size_t i = 0; i < columns.size(); ++i) {
        output->append_column(std::move(columns[i]), slot_ids[i]);
    }
    *chunk = std::move(output);
    return Status::OK();
}

} // namespace starrocks::connector
