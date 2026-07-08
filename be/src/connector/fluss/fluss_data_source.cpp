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

#include "connector/fluss/fluss_data_source.h"

#include <arrow/record_batch.h>

#include <algorithm>
#include <fluss/fluss.hpp>
#include <limits>
#include <map>
#include <string_view>
#include <utility>

#include "connector/fluss/fluss_arrow_converter.h"
#include "connector/fluss/fluss_data_source_provider.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"

namespace starrocks::connector {
namespace {

constexpr const char* kScanModeBatch = "batch";
constexpr const char* kScanModeLog = "log";
constexpr int64_t kDefaultLogPollTimeoutMs = 1000;

Status fluss_status_to_status(const fluss::Result& result, std::string_view operation) {
    if (result.Ok()) {
        return Status::OK();
    }
    return Status::InternalError(std::string(operation) + " failed with Fluss error " +
                                 std::to_string(result.error_code) + ": " + result.error_message);
}

std::string get_property(const std::map<std::string, std::string>& properties, const std::string& key,
                         const std::string& default_value = "") {
    auto iter = properties.find(key);
    return iter == properties.end() ? default_value : iter->second;
}

} // namespace

FlussDataSource::~FlussDataSource() = default;

FlussDataSource::FlussDataSource(const FlussDataSourceProvider* provider, const TScanRange& scan_range)
        : _provider(provider) {
    if (scan_range.__isset.fluss_scan_range) {
        _fluss_scan_range = scan_range.fluss_scan_range;
        _has_scan_range = true;
    }
}

std::string FlussDataSource::name() const {
    return "FlussDataSource";
}

Status FlussDataSource::open(RuntimeState* state) {
    RETURN_IF_ERROR(_init_params(state));
    RETURN_IF_ERROR(_open_fluss());
    return Status::OK();
}

void FlussDataSource::close(RuntimeState* state) {
    _arrow_batches = {};
    _batch_scanner.reset();
    _log_scanner.reset();
    _table.reset();
    _connection.reset();
}

Status FlussDataSource::get_next(RuntimeState* state, ChunkPtr* chunk) {
    DCHECK(state != nullptr && chunk != nullptr);
    RETURN_IF_CANCELLED(state);
    SCOPED_RAW_TIMER(&_cpu_time_ns);

    while (_arrow_batches.empty()) {
        RETURN_IF_ERROR(_fill_arrow_batches());
        if (_eof && _arrow_batches.empty()) {
            return Status::EndOfFile("");
        }
    }

    auto batch = std::move(_arrow_batches.front());
    _arrow_batches.pop();
    RETURN_IF_ERROR(convert_arrow_record_batch_to_chunk(*batch, *_tuple_desc, chunk));
    _raw_rows_read += batch->num_rows();
    _rows_read += (*chunk)->num_rows();
    _bytes_read += (*chunk)->bytes_usage();
    return Status::OK();
}

int64_t FlussDataSource::raw_rows_read() const {
    return _raw_rows_read;
}

int64_t FlussDataSource::num_rows_read() const {
    return _rows_read;
}

int64_t FlussDataSource::num_bytes_read() const {
    return _bytes_read;
}

int64_t FlussDataSource::cpu_time_spent() const {
    return _cpu_time_ns;
}

Status FlussDataSource::_init_params(RuntimeState* state) {
    if (!_has_scan_range) {
        return Status::InternalError("Fluss scan range is not set");
    }

    _tuple_desc = state->desc_tbl().get_tuple_descriptor(_provider->_fluss_scan_node.tuple_id);
    if (_tuple_desc == nullptr) {
        return Status::InternalError("Failed to get tuple descriptor for Fluss scan");
    }

    const auto& scan_node = _provider->_fluss_scan_node;
    std::string scan_mode = _fluss_scan_range.__isset.scan_mode
                                    ? _fluss_scan_range.scan_mode
                                    : (scan_node.__isset.scan_mode ? scan_node.scan_mode : kScanModeBatch);
    _use_log_scanner = scan_mode == kScanModeLog;
    if (!_use_log_scanner && scan_mode != kScanModeBatch) {
        return Status::InvalidArgument("Unsupported Fluss scan mode: " + scan_mode);
    }

    bool is_changelog = _fluss_scan_range.__isset.is_changelog
                                ? _fluss_scan_range.is_changelog
                                : (scan_node.__isset.is_changelog && scan_node.is_changelog);
    if (is_changelog) {
        return Status::NotSupported(
                "Fluss primary-key changelog scans require record-mode conversion; the StarRocks connector currently "
                "supports Arrow batch scans");
    }
    return Status::OK();
}

Status FlussDataSource::_open_fluss() {
    const auto& scan_node = _provider->_fluss_scan_node;

    fluss::Configuration config;
    config.bootstrap_servers = _fluss_scan_range.bootstrap_servers;
    if (config.bootstrap_servers.empty() && scan_node.__isset.bootstrap_servers) {
        config.bootstrap_servers = scan_node.bootstrap_servers;
    }

    std::map<std::string, std::string> properties =
            scan_node.__isset.fluss_properties ? scan_node.fluss_properties : std::map<std::string, std::string>();
    if (_fluss_scan_range.__isset.fluss_properties) {
        properties.insert(_fluss_scan_range.fluss_properties.begin(), _fluss_scan_range.fluss_properties.end());
    }
    if (config.bootstrap_servers.empty()) {
        config.bootstrap_servers = get_property(properties, "bootstrap.servers", config.bootstrap_servers);
    }
    config.security_protocol =
            _fluss_scan_range.__isset.security_protocol
                    ? _fluss_scan_range.security_protocol
                    : (scan_node.__isset.security_protocol
                               ? scan_node.security_protocol
                               : get_property(properties, "security.protocol", config.security_protocol));
    config.security_sasl_username =
            _fluss_scan_range.__isset.sasl_username
                    ? _fluss_scan_range.sasl_username
                    : (scan_node.__isset.sasl_username ? scan_node.sasl_username
                                                       : get_property(properties, "sasl.username"));
    config.security_sasl_password =
            _fluss_scan_range.__isset.sasl_password
                    ? _fluss_scan_range.sasl_password
                    : (scan_node.__isset.sasl_password ? scan_node.sasl_password
                                                       : get_property(properties, "sasl.password"));
    if (properties.count("scanner.remote-log-prefetch-num") != 0) {
        config.scanner_remote_log_prefetch_num = std::stoull(properties["scanner.remote-log-prefetch-num"]);
    }
    if (properties.count("scanner.log-fetch-max-bytes") != 0) {
        config.scanner_log_fetch_max_bytes = std::stoi(properties["scanner.log-fetch-max-bytes"]);
    }

    _connection = std::make_unique<fluss::Connection>();
    RETURN_IF_ERROR(fluss_status_to_status(fluss::Connection::Create(config, *_connection), "Create Fluss connection"));

    _table = std::make_unique<fluss::Table>();
    RETURN_IF_ERROR(fluss_status_to_status(
            _connection->GetTable(fluss::TablePath(_fluss_scan_range.database_name, _fluss_scan_range.table_name),
                                  *_table),
            "Get Fluss table"));

    auto table_scan = _table->NewScan();
    std::vector<std::string> projection;
    if (_fluss_scan_range.__isset.projected_columns) {
        projection = _fluss_scan_range.projected_columns;
    } else if (scan_node.__isset.projected_columns) {
        projection = scan_node.projected_columns;
    }
    if (!projection.empty()) {
        table_scan.ProjectByName(std::move(projection));
    }

    int32_t limit = 0;
    if (_fluss_scan_range.__isset.limit) {
        limit = _fluss_scan_range.limit;
    } else if (scan_node.__isset.limit) {
        limit = scan_node.limit;
    } else if (_read_limit > 0) {
        limit = static_cast<int32_t>(std::min<int64_t>(_read_limit, std::numeric_limits<int32_t>::max()));
    }
    if (_use_log_scanner) {
        if (!_fluss_scan_range.__isset.bucket_id) {
            return Status::InternalError("Fluss log scan range must set bucket_id");
        }
        _log_scanner = std::make_unique<fluss::LogScanner>();
        RETURN_IF_ERROR(fluss_status_to_status(table_scan.CreateRecordBatchLogScanner(*_log_scanner),
                                               "Create Fluss log scanner"));

        int64_t start_offset =
                _fluss_scan_range.__isset.start_offset ? _fluss_scan_range.start_offset : fluss::EARLIEST_OFFSET;
        if (_fluss_scan_range.__isset.partition_id) {
            RETURN_IF_ERROR(fluss_status_to_status(
                    _log_scanner->SubscribePartitionBuckets(_fluss_scan_range.partition_id, _fluss_scan_range.bucket_id,
                                                            start_offset),
                    "Subscribe Fluss partition bucket"));
        } else {
            RETURN_IF_ERROR(fluss_status_to_status(_log_scanner->Subscribe(_fluss_scan_range.bucket_id, start_offset),
                                                   "Subscribe Fluss bucket"));
        }
    } else {
        if (!_fluss_scan_range.__isset.table_id || !_fluss_scan_range.__isset.bucket_id) {
            return Status::InternalError("Fluss batch scan range must set table_id and bucket_id");
        }
        _batch_scanner = std::make_unique<fluss::BatchScanner>();
        fluss::TableBucket bucket;
        bucket.table_id = _fluss_scan_range.table_id;
        bucket.bucket_id = _fluss_scan_range.bucket_id;
        if (_fluss_scan_range.__isset.partition_id) {
            bucket.partition_id = _fluss_scan_range.partition_id;
        }
        // The Fluss C++ SDK exposes batch scans as limit scans, so even a StarRocks full scan needs a
        // positive per-bucket upper bound. Use INT32_MAX when SQL did not push a smaller LIMIT.
        if (limit <= 0) {
            limit = std::numeric_limits<int32_t>::max();
        }
        table_scan.Limit(limit);
        RETURN_IF_ERROR(fluss_status_to_status(table_scan.CreateBucketBatchScanner(bucket, *_batch_scanner),
                                               "Create Fluss bucket batch scanner"));
    }
    return Status::OK();
}

Status FlussDataSource::_fill_arrow_batches() {
    if (_eof) {
        return Status::OK();
    }

    fluss::ArrowRecordBatches batches;
    if (_use_log_scanner) {
        RETURN_IF_ERROR(fluss_status_to_status(_log_scanner->PollRecordBatch(kDefaultLogPollTimeoutMs, batches),
                                               "Poll Fluss Arrow record batches"));
        if (batches.Empty()) {
            _eof = true;
            return Status::OK();
        }
    } else {
        RETURN_IF_ERROR(fluss_status_to_status(_batch_scanner->NextBatch(batches), "Read Fluss Arrow batch"));
        if (batches.Empty()) {
            _eof = true;
            return Status::OK();
        }
    }

    for (const auto& fluss_batch : batches) {
        auto batch = fluss_batch->GetArrowRecordBatch();
        if (batch == nullptr || batch->num_rows() == 0) {
            continue;
        }
        if (_fluss_scan_range.__isset.end_offset) {
            int64_t base_offset = fluss_batch->GetBaseOffset();
            int64_t end_offset = _fluss_scan_range.end_offset;
            if (base_offset >= end_offset) {
                _eof = true;
                break;
            }
            int64_t rows_to_keep = std::min<int64_t>(batch->num_rows(), end_offset - base_offset);
            if (rows_to_keep < batch->num_rows()) {
                batch = batch->Slice(0, rows_to_keep);
                _eof = true;
            }
        }
        _arrow_batches.emplace(std::move(batch));
    }
    return Status::OK();
}

} // namespace starrocks::connector
