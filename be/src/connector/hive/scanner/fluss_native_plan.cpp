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

#include "connector/hive/scanner/fluss_native_plan.h"

#include <algorithm>
#include <fluss.hpp>
#include <limits>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "connector/hive/scanner/fluss_native_utils.h"

namespace starrocks {
namespace {

uint64_t saturating_add(uint64_t left, uint64_t right) {
    return right > std::numeric_limits<uint64_t>::max() - left ? std::numeric_limits<uint64_t>::max() : left + right;
}

} // namespace

Status plan_fluss_union_read(const TFlussNativePlanRequest& request, TFlussNativePlanResult* result) {
    if (!request.__isset.database_name || request.database_name.empty() || !request.__isset.table_name ||
        request.table_name.empty()) {
        return Status::InvalidArgument("Native Fluss planning requires database_name and table_name");
    }
    if (!request.__isset.runtime_options) {
        return Status::InvalidArgument("Native Fluss planning requires runtime_options");
    }
    fluss::Configuration config;
    RETURN_IF_ERROR(build_fluss_configuration(request.runtime_options, &config));
    if (request.__isset.timeout_ms && request.timeout_ms > 0) {
        config.connect_timeout_ms = std::min<uint64_t>(config.connect_timeout_ms, request.timeout_ms);
    }

    fluss::Connection connection;
    RETURN_IF_ERROR(fluss_result_to_status(fluss::Connection::Create(config, connection), "Create Fluss connection"));

    fluss::Table table;
    RETURN_IF_ERROR(fluss_result_to_status(
            connection.GetTable(fluss::TablePath(request.database_name, request.table_name), table),
            "Open Fluss table"));

    std::unordered_map<std::string, std::string> lake_properties;
    fluss::LakeReadOptions unused_read_options;
    collect_fluss_lake_options(request.runtime_options, &lake_properties, &unused_read_options);

    fluss::LakeScan scan;
    RETURN_IF_ERROR(fluss_result_to_status(table.NewLakeScan(lake_properties, scan), "Create Fluss UnionRead scan"));
    fluss::TableInfo table_info = table.GetTableInfo();

    if (request.__isset.projected_fields && !request.projected_fields.empty()) {
        std::vector<size_t> projection;
        projection.reserve(request.projected_fields.size());
        for (const std::string& field_name : request.projected_fields) {
            auto iterator =
                    std::find_if(table_info.schema.columns.begin(), table_info.schema.columns.end(),
                                 [&field_name](const fluss::Column& column) { return column.name == field_name; });
            if (iterator == table_info.schema.columns.end()) {
                return Status::InvalidArgument("Projected StarRocks column is missing from Fluss: " + field_name);
            }
            projection.emplace_back(std::distance(table_info.schema.columns.begin(), iterator));
        }
        RETURN_IF_ERROR(fluss_result_to_status(scan.ProjectByIndex(projection), "Apply Fluss UnionRead projection"));
    }
    if (request.__isset.predicate) {
        fluss::LakePredicate predicate;
        RETURN_IF_ERROR(convert_fluss_native_predicate(request.predicate, table_info, &predicate));
        RETURN_IF_ERROR(fluss_result_to_status(scan.SetFilter(predicate), "Apply Fluss UnionRead predicate"));
    }

    TFlussReadMode::type read_mode = request.__isset.read_mode ? request.read_mode : TFlussReadMode::UNION;
    if (read_mode == TFlussReadMode::LAKE_ONLY) {
        RETURN_IF_ERROR(
                fluss_result_to_status(scan.SetReadMode(fluss::LakeReadMode::LakeOnly), "Set Fluss lake-only mode"));
    } else if (read_mode == TFlussReadMode::LOG_ONLY) {
        RETURN_IF_ERROR(
                fluss_result_to_status(scan.SetReadMode(fluss::LakeReadMode::LogOnly), "Set Fluss log-only mode"));
    } else if (read_mode != TFlussReadMode::UNION) {
        return Status::InvalidArgument("Unsupported native Fluss read mode");
    }

    if (request.__isset.target_parallelism && request.target_parallelism > 0) {
        RETURN_IF_ERROR(fluss_result_to_status(scan.SetTargetParallelism(request.target_parallelism),
                                               "Set Fluss UnionRead target parallelism"));
    }
    if (request.__isset.batch_size && request.batch_size > 0) {
        RETURN_IF_ERROR(
                fluss_result_to_status(scan.SetBatchSize(request.batch_size), "Set Fluss UnionRead batch size"));
    }

    fluss::LakeReadPlan plan;
    int64_t timeout_ms = request.__isset.timeout_ms ? request.timeout_ms : 0;
    RETURN_IF_ERROR(fluss_result_to_status(scan.Plan(timeout_ms, plan), "Plan Fluss UnionRead"));

    std::vector<TFlussNativeSplit> splits;
    splits.reserve(plan.SplitCount());
    uint64_t estimated_rows = 0;
    uint64_t estimated_bytes = 0;
    bool has_estimated_rows = true;
    bool has_estimated_bytes = true;
    for (size_t index = 0; index < plan.SplitCount(); ++index) {
        fluss::LakeReadSplit fluss_split;
        RETURN_IF_ERROR(fluss_result_to_status(plan.GetSplit(index, fluss_split), "Get Fluss UnionRead split"));

        TFlussNativeSplit split;
        split.__set_encoded_split(std::string(reinterpret_cast<const char*>(fluss_split.encoded_split.data()),
                                              fluss_split.encoded_split.size()));
        split.__set_split_id(fluss_split.split_id);
        split.__set_bucket_id(fluss_split.bucket_id);
        split.__set_descriptor_version(static_cast<int32_t>(fluss_split.descriptor_version));
        if (fluss_split.partition_id.has_value()) {
            split.__set_partition_id(*fluss_split.partition_id);
        }
        if (!fluss_split.partition_name.empty()) {
            split.__set_partition_name(fluss_split.partition_name);
        }
        if (fluss_split.estimated_rows.has_value()) {
            split.__set_estimated_rows(static_cast<int64_t>(
                    std::min<uint64_t>(*fluss_split.estimated_rows, std::numeric_limits<int64_t>::max())));
            estimated_rows = saturating_add(estimated_rows, *fluss_split.estimated_rows);
        } else {
            has_estimated_rows = false;
        }
        if (fluss_split.estimated_bytes.has_value()) {
            split.__set_estimated_bytes(static_cast<int64_t>(
                    std::min<uint64_t>(*fluss_split.estimated_bytes, std::numeric_limits<int64_t>::max())));
            estimated_bytes = saturating_add(estimated_bytes, *fluss_split.estimated_bytes);
        } else {
            has_estimated_bytes = false;
        }
        splits.emplace_back(std::move(split));
    }

    result->__set_splits(std::move(splits));
    if (has_estimated_rows) {
        result->__set_estimated_rows(
                static_cast<int64_t>(std::min<uint64_t>(estimated_rows, std::numeric_limits<int64_t>::max())));
    }
    if (has_estimated_bytes) {
        result->__set_estimated_bytes(
                static_cast<int64_t>(std::min<uint64_t>(estimated_bytes, std::numeric_limits<int64_t>::max())));
    }
    return Status::OK();
}

} // namespace starrocks
