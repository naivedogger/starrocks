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

#pragma once

#include <memory>
#include <queue>

#include "connector/data_source.h"
#include "gen_cpp/PlanNodes_types.h"

namespace arrow {
class RecordBatch;
}

namespace fluss {
class BatchScanner;
class Connection;
class LogScanner;
class Table;
} // namespace fluss

namespace starrocks::connector {

class FlussDataSourceProvider;

class FlussDataSource final : public DataSource {
public:
    ~FlussDataSource() override;

    FlussDataSource(const FlussDataSourceProvider* provider, const TScanRange& scan_range);

    std::string name() const override;
    Status open(RuntimeState* state) override;
    void close(RuntimeState* state) override;
    Status get_next(RuntimeState* state, ChunkPtr* chunk) override;

    int64_t raw_rows_read() const override;
    int64_t num_rows_read() const override;
    int64_t num_bytes_read() const override;
    int64_t cpu_time_spent() const override;

private:
    Status _init_params(RuntimeState* state);
    Status _open_fluss();
    Status _fill_arrow_batches();

    const FlussDataSourceProvider* _provider = nullptr;
    TFlussScanRange _fluss_scan_range;
    bool _has_scan_range = false;
    bool _use_log_scanner = false;
    bool _eof = false;

    std::unique_ptr<fluss::Connection> _connection;
    std::unique_ptr<fluss::Table> _table;
    std::unique_ptr<fluss::LogScanner> _log_scanner;
    std::unique_ptr<fluss::BatchScanner> _batch_scanner;
    std::queue<std::shared_ptr<arrow::RecordBatch>> _arrow_batches;

    int64_t _rows_read = 0;
    int64_t _raw_rows_read = 0;
    int64_t _bytes_read = 0;
    int64_t _cpu_time_ns = 0;
};

} // namespace starrocks::connector
