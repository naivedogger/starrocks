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

#include "connector/hive/scanner/fluss_arrow_converter.h"

#include <arrow/record_batch.h>

#include <algorithm>
#include <string>

#include "column/arrow/arrow_to_starrocks_converter.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "runtime/descriptors.h"

namespace starrocks {
namespace {

std::string slot_column_name(const SlotDescriptor& slot) {
    return std::string(slot.col_name());
}

} // namespace

Status convert_fluss_arrow_batch_to_chunk(const arrow::RecordBatch& batch, const TupleDescriptor& tuple_desc,
                                          std::string_view timezone, ChunkPtr* chunk) {
    Columns columns;
    std::vector<SlotId> slot_ids;
    Filter chunk_filter(batch.num_rows(), 1);
    ArrowConvertContext convert_context;
    convert_context.timezone = std::string(timezone);

    for (SlotDescriptor* slot : tuple_desc.slots()) {
        if (!slot->is_materialized()) {
            continue;
        }
        int field_index = batch.schema()->GetFieldIndex(std::string(slot->col_name()));
        if (field_index < 0) {
            return Status::InternalError("Fluss Arrow batch missing projected column: " + slot_column_name(*slot));
        }

        const auto& array = *batch.column(field_index);
        TypeDescriptor raw_type;
        ConvertFuncTree convert_func;
        bool need_cast = false;
        RETURN_IF_ERROR(build_arrow_column_convert_plan(array.type().get(), &slot->type(), slot->is_nullable(),
                                                        &raw_type, &convert_func, need_cast, false));
        if (need_cast) {
            return Status::NotSupported("Fluss Arrow type requires an unsupported StarRocks cast for column: " +
                                        slot_column_name(*slot));
        }

        auto column = create_arrow_column_convert_dest(slot->type(), raw_type, false, slot->is_nullable());
        column->reserve(batch.num_rows());
        convert_context.set_current_column(slot->col_name(), slot->type());
        RETURN_IF_ERROR(convert_arrow_array_to_column(&convert_func, batch.num_rows(), &array, column.get(), 0, 0,
                                                      &chunk_filter, &convert_context));
        if (std::find(chunk_filter.begin(), chunk_filter.end(), 0) != chunk_filter.end()) {
            return Status::DataQualityError("Invalid Arrow value for Fluss column: " + slot_column_name(*slot));
        }
        columns.emplace_back(std::move(column));
        slot_ids.emplace_back(slot->id());
    }

    auto output = std::make_shared<Chunk>();
    for (size_t index = 0; index < columns.size(); ++index) {
        output->append_column(std::move(columns[index]), slot_ids[index]);
    }
    if (columns.empty()) {
        output->set_num_rows(batch.num_rows());
    }
    *chunk = std::move(output);
    return Status::OK();
}

} // namespace starrocks
