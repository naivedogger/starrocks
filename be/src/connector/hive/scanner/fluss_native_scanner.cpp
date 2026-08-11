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

#include "connector/hive/scanner/fluss_native_scanner.h"

#include <arrow/record_batch.h>
#include <arrow/util/byte_size.h>

#include <algorithm>
#include <fluss.hpp>
#include <string>
#include <utility>

#include "connector/hive/scanner/fluss_arrow_converter.h"
#include "connector/hive/scanner/fluss_native_utils.h"
#include "runtime/descriptors_ext.h"
#include "runtime/runtime_state.h"

namespace starrocks {
namespace {

constexpr int64_t FLUSS_NEXT_BATCH_POLL_TIMEOUT_MS = 200;

} // namespace

class FlussNativeScanner::Impl {
public:
    const FlussTableDescriptor* table_descriptor = nullptr;
    std::unique_ptr<fluss::Connection> connection;
    std::unique_ptr<fluss::Table> table;
    std::unique_ptr<fluss::LakeScan> scan;
    std::unique_ptr<fluss::LakeReader> reader;
    bool finished = false;
};

FlussNativeScanner::FlussNativeScanner() : _impl(std::make_unique<Impl>()) {}

FlussNativeScanner::~FlussNativeScanner() = default;

Status FlussNativeScanner::do_init(RuntimeState* runtime_state, const HdfsScannerContext& scanner_ctx) {
    _impl->table_descriptor = dynamic_cast<const FlussTableDescriptor*>(scanner_ctx.hive_table);
    if (_impl->table_descriptor == nullptr) {
        return Status::InternalError("Native Fluss scanner requires a Fluss table descriptor");
    }
    if (scanner_ctx.scan_range == nullptr || !scanner_ctx.scan_range->__isset.use_fluss_native_reader ||
        !scanner_ctx.scan_range->use_fluss_native_reader) {
        return Status::InternalError("Native Fluss scan range is not enabled");
    }
    if (!scanner_ctx.scan_range->__isset.fluss_native_split || scanner_ctx.scan_range->fluss_native_split.empty()) {
        return Status::InvalidArgument("Native Fluss scan range is missing its opaque UnionRead split");
    }
    _scanner_ctx->format_scan_context.options.use_count_opt = false;
    _scanner_ctx->format_scan_context.options.use_min_max_opt = false;
    return Status::OK();
}

Status FlussNativeScanner::do_open(RuntimeState* runtime_state) {
    const auto& runtime_options = _impl->table_descriptor->get_runtime_options();
    fluss::Configuration config;
    RETURN_IF_ERROR(build_fluss_configuration(runtime_options, &config));

    _impl->connection = std::make_unique<fluss::Connection>();
    RETURN_IF_ERROR(
            fluss_result_to_status(fluss::Connection::Create(config, *_impl->connection), "Create Fluss connection"));

    _impl->table = std::make_unique<fluss::Table>();
    RETURN_IF_ERROR(fluss_result_to_status(
            _impl->connection->GetTable(fluss::TablePath(std::string(_impl->table_descriptor->database()),
                                                         std::string(_impl->table_descriptor->name())),
                                        *_impl->table),
            "Open Fluss table"));

    std::unordered_map<std::string, std::string> lake_properties;
    fluss::LakeReadOptions read_options;
    const auto& query_mem_tracker = runtime_state->query_mem_tracker_ptr();
    if (query_mem_tracker != nullptr && query_mem_tracker->limit() > 0) {
        read_options.memory_limit_bytes = static_cast<size_t>(query_mem_tracker->limit());
    }
    collect_fluss_lake_options(runtime_options, &lake_properties, &read_options);

    _impl->scan = std::make_unique<fluss::LakeScan>();
    RETURN_IF_ERROR(fluss_result_to_status(_impl->table->NewLakeScan(lake_properties, *_impl->scan),
                                           "Create Fluss UnionRead scan"));

    fluss::TableInfo table_info = _impl->table->GetTableInfo();
    std::vector<size_t> projection;
    projection.reserve(_scanner_ctx->materialize_slots.size());
    for (const SlotDescriptor* slot : _scanner_ctx->materialize_slots) {
        auto iterator = std::find_if(
                table_info.schema.columns.begin(), table_info.schema.columns.end(),
                [slot](const fluss::Column& column) { return column.name == std::string(slot->col_name()); });
        if (iterator == table_info.schema.columns.end()) {
            return Status::InvalidArgument("Projected StarRocks column is missing from Fluss: " +
                                           std::string(slot->col_name()));
        }
        projection.emplace_back(std::distance(table_info.schema.columns.begin(), iterator));
    }
    // Keep at least one physical Arrow column for scans such as COUNT(*) that
    // have no materialized StarRocks slots. An empty Arrow projection cannot
    // carry the source row count through RecordBatch.
    if (!projection.empty()) {
        RETURN_IF_ERROR(
                fluss_result_to_status(_impl->scan->ProjectByIndex(projection), "Apply Fluss UnionRead projection"));
    }

    const auto& scan_range = *_scanner_ctx->scan_range;
    if (scan_range.__isset.fluss_predicate) {
        fluss::LakePredicate predicate;
        RETURN_IF_ERROR(convert_fluss_native_predicate(scan_range.fluss_predicate, table_info, &predicate));
        RETURN_IF_ERROR(fluss_result_to_status(_impl->scan->SetFilter(predicate), "Apply Fluss UnionRead predicate"));
    }
    TFlussReadMode::type read_mode =
            scan_range.__isset.fluss_read_mode ? scan_range.fluss_read_mode : TFlussReadMode::UNION;
    if (read_mode == TFlussReadMode::LAKE_ONLY) {
        RETURN_IF_ERROR(fluss_result_to_status(_impl->scan->SetReadMode(fluss::LakeReadMode::LakeOnly),
                                               "Set Fluss lake-only read mode"));
    } else if (read_mode == TFlussReadMode::LOG_ONLY) {
        RETURN_IF_ERROR(fluss_result_to_status(_impl->scan->SetReadMode(fluss::LakeReadMode::LogOnly),
                                               "Set Fluss log-only read mode"));
    } else if (read_mode != TFlussReadMode::UNION) {
        return Status::InvalidArgument("Unsupported native Fluss read mode");
    }
    RETURN_IF_ERROR(fluss_result_to_status(_impl->scan->SetBatchSize(runtime_state->chunk_size()),
                                           "Set Fluss UnionRead batch size"));

    _impl->reader = std::make_unique<fluss::LakeReader>();
    RETURN_IF_ERROR(fluss_result_to_status(_impl->scan->CreateReader(read_options, *_impl->reader),
                                           "Create Fluss UnionRead reader"));
    std::vector<uint8_t> encoded_split(scan_range.fluss_native_split.begin(), scan_range.fluss_native_split.end());
    RETURN_IF_ERROR(
            fluss_result_to_status(_impl->reader->OpenSplit(encoded_split), "Open Fluss UnionRead split"));
    _scanner_ctx->profile.runtime_profile->add_info_string("FlussReader", "native-union-read");
    if (scan_range.__isset.fluss_split_id) {
        _scanner_ctx->profile.runtime_profile->add_info_string("FlussSplit", scan_range.fluss_split_id);
    }
    return Status::OK();
}

void FlussNativeScanner::do_close(RuntimeState* runtime_state) noexcept {
    _impl->reader.reset();
    _impl->scan.reset();
    _impl->table.reset();
    _impl->connection.reset();
}

Status FlussNativeScanner::do_get_next(RuntimeState* runtime_state, ChunkPtr* chunk) {
    if (_impl->finished) {
        return Status::EndOfFile("");
    }
    while (true) {
        RETURN_IF_ERROR(runtime_state->check_query_state("Native Fluss UnionRead scan was cancelled"));
        fluss::ArrowRecordBatches batches;
        bool timed_out = false;
        RETURN_IF_ERROR(fluss_result_to_status(
                _impl->reader->NextBatch(FLUSS_NEXT_BATCH_POLL_TIMEOUT_MS, batches, timed_out),
                "Read Fluss UnionRead Arrow batch"));
        if (timed_out) {
            continue;
        }
        if (batches.Empty()) {
            _impl->finished = true;
            return Status::EndOfFile("");
        }

        auto batch = batches[0]->GetArrowRecordBatch();
        if (batch == nullptr || batch->num_rows() == 0) {
            continue;
        }
        _app_stats.raw_rows_read += batch->num_rows();
        _app_stats.bytes_read += arrow::util::TotalBufferSize(*batch);
        return convert_fluss_arrow_batch_to_chunk(*batch, *_scanner_ctx->tuple_desc,
                                                  _impl->table_descriptor->get_time_zone(), chunk);
    }
}

} // namespace starrocks
