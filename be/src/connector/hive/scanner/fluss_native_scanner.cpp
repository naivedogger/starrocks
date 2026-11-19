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

#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>
#include <arrow/util/byte_size.h>
#include <dlfcn.h>
#include <strings.h>
#include <fluss_union.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <limits>
#include <mutex>
#include <unordered_map>

#include "common/thread/thread.h"
#include "connector/hive/scanner/fluss_arrow_converter.h"
#include "connector/hive/scanner/fluss_baseline_reader.h"
#include "runtime/current_thread.h"
#include "runtime/descriptors_ext.h"
#include "runtime/runtime_state.h"

namespace starrocks {
namespace {
struct Api {
    decltype(&fluss_union_client_create_cancellable) client_create = nullptr;
    decltype(&fluss_union_client_create_sasl) sasl = nullptr;
    decltype(&fluss_union_client_release) client_release = nullptr;
    decltype(&fluss_union_append_open_cancellable) open = nullptr;
    decltype(&fluss_union_bucket_open_with_baseline_cancellable) bucket_open = nullptr;
    decltype(&fluss_union_stream_poll) poll = nullptr;
    decltype(&fluss_union_stream_error_code) error_code = nullptr;
    decltype(&fluss_union_error_release) error_release = nullptr;
    decltype(&fluss_union_cancel_create) cancel_create = nullptr;
    decltype(&fluss_union_cancel) cancel = nullptr;
    decltype(&fluss_union_cancel_release) cancel_release = nullptr;

    Status load() {
        const char* path = std::getenv("FLUSS_UNION_LIBRARY");
        if (path == nullptr) return Status::NotSupported("FLUSS_UNION_LIBRARY is not configured on this BE");
        void* handle = dlopen(path, RTLD_NOW | RTLD_LOCAL);
        if (handle == nullptr) return Status::InternalError(dlerror());
#define LOAD(member, name)                                            \
    member = reinterpret_cast<decltype(member)>(dlsym(handle, name)); \
    if (member == nullptr) {                                          \
        std::string error = dlerror();                                \
        dlclose(handle);                                              \
        return Status::InternalError(error);                          \
    }
        LOAD(client_create, "fluss_union_client_create_cancellable");
        LOAD(sasl, "fluss_union_client_create_sasl");
        LOAD(client_release, "fluss_union_client_release");
        LOAD(open, "fluss_union_append_open_cancellable");
        LOAD(bucket_open, "fluss_union_bucket_open_with_baseline_cancellable");
        LOAD(poll, "fluss_union_stream_poll");
        LOAD(error_code, "fluss_union_stream_error_code");
        LOAD(error_release, "fluss_union_error_release");
        LOAD(cancel_create, "fluss_union_cancel_create");
        LOAD(cancel, "fluss_union_cancel");
        LOAD(cancel_release, "fluss_union_cancel_release");
#undef LOAD
        // Arrow buffers and exported callbacks may outlive individual scanners.
        return Status::OK();
    }
};

Api api;
std::once_flag load_once;
Status load_status;

Status ffi_status(int code, const char* message) {
    if (code == 0) return Status::OK();
    std::string detail = "Fluss error " + std::to_string(code) + ": " + (message ? message : "");
    if (code == FLUSS_UNION_CANCELLED) return Status::Cancelled(detail);
    if (code == FLUSS_UNION_MEMORY_LIMIT_EXCEEDED) return Status::MemoryLimitExceeded(detail);
    if (code == FLUSS_UNION_UNSUPPORTED_MERGE_ENGINE) return Status::NotSupported(detail);
    if (code == FLUSS_UNION_INVALID_ARGUMENT || code == FLUSS_UNION_SCHEMA_INCOMPATIBLE) {
        return Status::InvalidArgument(detail);
    }
    return Status::InternalError(detail);
}
Status scan_status(RuntimeState* state) {
    return state->is_cancelled() ? Status::Cancelled("Fluss union scan cancelled")
                                 : state->check_query_state("Fluss union scan");
}

// One watcher per BE, active only while opens borrow RuntimeState and a token.
// Removing an entry synchronizes with cancellation before either can be freed.
class InitializationCanceller {
public:
    Status start() {
        return Thread::create("fluss", "fluss-init-cancel", [this] { run(); }, &_thread);
    }
    ~InitializationCanceller() {
        {
            std::lock_guard lock(_mutex);
            _stopping = true;
        }
        _changed.notify_one();
        if (_thread) _thread->join();
    }
    void add(FlussUnionCancel* token, RuntimeState* state) {
        std::lock_guard lock(_mutex);
        _opening.emplace(token, state);
        _changed.notify_one();
    }
    void remove(FlussUnionCancel* token) {
        std::lock_guard lock(_mutex);
        _opening.erase(token);
    }

private:
    void run() {
        std::unique_lock lock(_mutex);
        while (!_stopping) {
            _changed.wait(lock, [this] { return _stopping || !_opening.empty(); });
            if (_stopping) break;
            for (const auto& [token, state] : _opening) {
                if (!scan_status(state).ok()) api.cancel(token);
            }
            _changed.wait_for(lock, std::chrono::milliseconds(100), [this] { return _stopping; });
        }
    }
    std::mutex _mutex;
    std::condition_variable _changed;
    std::unordered_map<FlussUnionCancel*, RuntimeState*> _opening;
    bool _stopping = false;
    scoped_refptr<Thread> _thread;
};

InitializationCanceller& initialization_canceller() {
    static InitializationCanceller instance;
    return instance;
}

// Rust allocations may run on Tokio threads with no query TLS. Charge retained
// PK state explicitly, while allocator hooks continue to account at process scope.
FlussUnionMemoryBudget query_budget(const std::shared_ptr<MemTracker>& tracker, RuntimeProfile* profile) {
    struct Owner {
        std::shared_ptr<MemTracker> tracker;
        RuntimeProfile::HighWaterMarkCounter* peak;
        RuntimeProfile::Counter* retained;
    };
    return {new Owner{tracker, ADD_PEAK_COUNTER(profile, "FlussPkStatePeak", TUnit::BYTES),
                      ADD_COUNTER(profile, "FlussPkStateRetained", TUnit::BYTES)},
            [](void* data, size_t bytes) noexcept {
                if (bytes > static_cast<size_t>(std::numeric_limits<int64_t>::max())) return false;
                auto* owner = static_cast<Owner*>(data);
                if (owner->tracker->try_consume_without_root(bytes) != nullptr) return false;
                owner->peak->add(bytes);
                COUNTER_UPDATE(owner->retained, bytes);
                return true;
            },
            [](void* data, size_t bytes) noexcept {
                auto* owner = static_cast<Owner*>(data);
                owner->tracker->release_without_root(bytes);
                owner->peak->add(-static_cast<int64_t>(bytes));
                COUNTER_UPDATE(owner->retained, -static_cast<int64_t>(bytes));
            },
            [](void* data) noexcept { delete static_cast<Owner*>(data); }};
}

StatusOr<std::shared_ptr<FlussUnionClient>> get_client(const std::string& bootstrap, const char* username, const char* password, const FlussUnionCancel* cancel) {
    static std::mutex mutex;
    static std::unordered_map<std::string, std::weak_ptr<FlussUnionClient>> clients;
    if (!username) {
        std::lock_guard lock(mutex);
        std::erase_if(clients, [](const auto& entry) { return entry.second.expired(); });
        if (auto found = clients.find(bootstrap); found != clients.end()) {
            if (auto client = found->second.lock()) return client;
        }
    }
    FlussUnionClient* raw = nullptr;
    char* error = nullptr;
    int code = username ? api.sasl(bootstrap.c_str(), username, password, cancel, &raw, &error)
                        : api.client_create(bootstrap.c_str(), cancel, &raw, &error);
    Status status = ffi_status(code, error);
    api.error_release(error);
    RETURN_IF_ERROR(status);
    auto client = std::shared_ptr<FlussUnionClient>(raw, api.client_release);
    if (username) return client; // Do not share connections across catalog identities.
    // Concurrent opens may establish connections; reuse the first live winner.
    // Neither connection creation nor destruction runs under the cache mutex.
    {
        std::lock_guard lock(mutex);
        if (auto existing = clients[bootstrap].lock()) return existing;
        clients[bootstrap] = client;
    }
    return client;
}
} // namespace

struct FlussNativeScanner::Impl {
    std::shared_ptr<FlussUnionClient> client;
    FlussUnionCancel* cancel = nullptr;
    ArrowArrayStream stream{};
    std::shared_ptr<arrow::Schema> schema;
    std::shared_ptr<arrow::RecordBatch> batch;
    Status baseline_failure;
    int64_t position = 0;
    MemTracker* process_tracker = nullptr;
};

FlussNativeScanner::FlussNativeScanner() : _impl(std::make_unique<Impl>()) {}
FlussNativeScanner::~FlussNativeScanner() {
    do_close(nullptr);
}

Status FlussNativeScanner::do_init(RuntimeState*, const HdfsScannerContext&) {
    _scanner_ctx->format_scan_context.options.use_count_opt = false;
    _scanner_ctx->format_scan_context.options.use_min_max_opt = false;
    return Status::OK();
}

Status FlussNativeScanner::do_open(RuntimeState* state) {
    _impl->process_tracker = state->query_mem_tracker_ptr().get();
    while (_impl->process_tracker->parent()) _impl->process_tracker = _impl->process_tracker->parent();
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(_impl->process_tracker);
    std::call_once(load_once, [] {
        load_status = api.load();
        if (load_status.ok()) load_status = initialization_canceller().start();
    });
    RETURN_IF_ERROR(load_status);
    const auto* table = dynamic_cast<const FlussTableDescriptor*>(_scanner_ctx->hive_table);
    if (table == nullptr) return Status::InvalidArgument("Native Fluss task requires a Fluss table");
    const bool pk = _scanner_ctx->scan_range->__isset.fluss_bucket_task;
    const auto& range =
            pk ? _scanner_ctx->scan_range->fluss_bucket_task.source : _scanner_ctx->scan_range->fluss_append_task;
    if (!range.__isset.table_id || !range.__isset.schema_id || !range.__isset.modified_time ||
        !range.__isset.snapshot_id || !range.__isset.partition_id || !range.__isset.bucket_id ||
        !range.__isset.start_offset || !range.__isset.stop_offset || !range.__isset.runtime_options) {
        return Status::InvalidArgument("Incomplete native Fluss task");
    }
    auto servers = range.runtime_options.find("bootstrap.servers");
    if (servers == range.runtime_options.end()) return Status::InvalidArgument("Missing Fluss bootstrap.servers");
    auto security = range.runtime_options.find("client.security.protocol");
    const char* username = nullptr;
    const char* password = nullptr;
    if (security != range.runtime_options.end() && strcasecmp(security->second.c_str(), "PLAINTEXT") != 0) {
        auto option = [&](const char* key) -> const char* {
            auto it = range.runtime_options.find(key);
            return it == range.runtime_options.end() ? nullptr : it->second.c_str();
        };
        const char* mechanism = option("client.security.sasl.mechanism");
        if (strcasecmp(security->second.c_str(), "SASL") || (mechanism && strcasecmp(mechanism, "PLAIN")))
            return Status::NotSupported("Native Fluss supports PLAINTEXT or SASL/PLAIN");
        username = option("client.security.sasl.username");
        password = option("client.security.sasl.password");
        if (!username || !*username || !password || !*password)
            return Status::InvalidArgument("Missing SASL/PLAIN credentials");
    }
    RETURN_IF_ERROR(scan_status(state));
    char* error = nullptr;
    FlussUnionCancel* operation = nullptr;
    int create_code = api.cancel_create(&operation, &error);
    Status create_status = ffi_status(create_code, error);
    api.error_release(error);
    RETURN_IF_ERROR(create_status);
    DeferOp release_operation([&] { api.cancel_release(operation); });
    initialization_canceller().add(operation, state);
    DeferOp stop_watching([&] { initialization_canceller().remove(operation); });
    auto client = get_client(servers->second, username, password, operation);
    RETURN_IF_ERROR(scan_status(state));
    ASSIGN_OR_RETURN(_impl->client, std::move(client));
    std::vector<FlussUnionProperty> properties;
    for (const auto& [key, value] : range.runtime_options) {
        if (key.starts_with("table.datalake.")) properties.push_back({key.c_str(), value.c_str()});
    }
    FlussUnionAppendTask task{range.table_id,     range.schema_id, range.modified_time, range.snapshot_id,
                              range.partition_id, range.bucket_id, range.start_offset,  range.stop_offset};
    int code;
    if (pk) {
        const auto& bucket_task = _scanner_ctx->scan_range->fluss_bucket_task;
        if (!bucket_task.__isset.source || !bucket_task.__isset.log_ranges) {
            return Status::InvalidArgument("Incomplete native Fluss bucket task");
        }
        FlussUnionBoundary boundary{range.table_id, range.schema_id, range.modified_time, range.snapshot_id};
        std::vector<FlussUnionLogRange> ranges;
        for (const auto& log : bucket_task.log_ranges) {
            if (!log.__isset.bucket_id || !log.__isset.start_offset || !log.__isset.stop_offset ||
                !log.__isset.has_lake_baseline)
                return Status::InvalidArgument("Incomplete frozen Fluss log range");
            ranges.push_back({log.bucket_id, log.start_offset, log.stop_offset, log.has_lake_baseline});
        }
        ArrowArrayStream baseline{};
        DeferOp release_baseline([&] {
            if (baseline.release) baseline.release(&baseline);
        });
        if (bucket_task.__isset.baseline_files) {
            RETURN_IF_ERROR(export_fluss_baseline(state, *_scanner_ctx, &baseline, &_impl->baseline_failure));
        }
        auto memory = query_budget(state->query_mem_tracker_ptr(), _scanner_ctx->profile.runtime_profile);
        code = api.bucket_open(_impl->client.get(), std::string(table->database()).c_str(),
                               std::string(table->name()).c_str(), &boundary, ranges.data(), ranges.size(),
                               range.bucket_id, 0, &memory, baseline.release ? &baseline : nullptr, properties.data(),
                               properties.size(), operation, &_impl->stream, &_impl->cancel, &error);
    } else {
        code = api.open(_impl->client.get(), std::string(table->database()).c_str(), std::string(table->name()).c_str(),
                        &task, properties.data(), properties.size(), operation, &_impl->stream, &_impl->cancel, &error);
    }
    Status status = ffi_status(code, error);
    api.error_release(error);
    RETURN_IF_ERROR(scan_status(state));
    RETURN_IF_ERROR(status);
    ArrowSchema schema{};
    code = _impl->stream.get_schema(&_impl->stream, &schema);
    if (code != 0) {
        return ffi_status(api.error_code(&_impl->stream), _impl->stream.get_last_error(&_impl->stream));
    }
    auto imported = arrow::ImportSchema(&schema);
    if (!imported.ok()) return Status::InternalError(imported.status().ToString());
    _impl->schema = *imported;
    if (pk && _scanner_ctx->scan_range->fluss_bucket_task.__isset.baseline_files) {
        _scanner_ctx->profile.runtime_profile->add_info_string("FlussBaselineReader", "sr-parquet");
    }
    auto* profile = _scanner_ctx->profile.runtime_profile;
    // Count only this worker's assigned, non-empty tail, not all ranges carried by FE.
    if (pk) {
        for (const auto& r : _scanner_ctx->scan_range->fluss_bucket_task.log_ranges) {
            if (r.bucket_id == range.bucket_id && r.stop_offset > r.start_offset)
                COUNTER_UPDATE(ADD_COUNTER(profile, "FlussNonemptyTails", TUnit::UNIT), 1);
        }
    } else if (range.snapshot_id < 0 && range.stop_offset > range.start_offset) {
        COUNTER_UPDATE(ADD_COUNTER(profile, "FlussNonemptyTails", TUnit::UNIT), 1);
    } else if (range.snapshot_id >= 0) {
        COUNTER_UPDATE(ADD_COUNTER(profile, "FlussLakeSnapshots", TUnit::UNIT), 1);
    }
    if (pk) _scanner_ctx->profile.runtime_profile->add_info_string("FlussMemoryBudget", "query-tracker");
    _scanner_ctx->profile.runtime_profile->add_info_string("FlussReader", pk ? "rust-pk-bucket" : "rust-append");
    return Status::OK();
}

Status FlussNativeScanner::do_get_next(RuntimeState* state, ChunkPtr* chunk) {
    while (!_impl->batch || _impl->position == _impl->batch->num_rows()) {
        // check_query_state deliberately excludes cancellation. The enclosing
        // scanner check cannot run while this loop is waiting for a Rust batch.
        Status query = scan_status(state);
        if (!query.ok()) {
            api.cancel(_impl->cancel);
            return query;
        }
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(_impl->process_tracker);
        ArrowArray array{};
        bool timed_out = false;
        // Yield the scanner's cancellation check without spawning one watcher
        // thread per split. Timeout preserves the pending Rust stream.
        int code = api.poll(&_impl->stream, &array, 100, &timed_out);
        if (code != 0) {
            RETURN_IF_ERROR(_impl->baseline_failure);
            return ffi_status(api.error_code(&_impl->stream), _impl->stream.get_last_error(&_impl->stream));
        }
        if (timed_out) continue;
        if (array.release == nullptr) return Status::EndOfFile("");
        auto imported = arrow::ImportRecordBatch(&array, _impl->schema);
        if (!imported.ok()) return Status::InternalError(imported.status().ToString());
        _impl->batch = *imported;
        _impl->position = 0;
        _app_stats.raw_rows_read += _impl->batch->num_rows();
        _app_stats.bytes_read += arrow::util::TotalBufferSize(*_impl->batch);
    }
    int64_t count = std::min<int64_t>(state->chunk_size(), _impl->batch->num_rows() - _impl->position);
    auto batch = _impl->batch->Slice(_impl->position, count);
    _impl->position += count;
    RETURN_IF_ERROR(convert_fluss_arrow_batch_to_chunk(*batch, *_scanner_ctx->tuple_desc, state->timezone(), chunk));
    RETURN_IF_ERROR(_scanner_ctx->format_scan_context.append_side_columns_to_chunk(chunk, count));
    RETURN_IF_ERROR(_scanner_ctx->format_scan_context.evaluate_all_predicates(chunk));
    return Status::OK();
}

void FlussNativeScanner::do_close(RuntimeState*) noexcept {
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(_impl->process_tracker);
    if (_impl->cancel) api.cancel(_impl->cancel);
    if (_impl->stream.release) _impl->stream.release(&_impl->stream);
    if (_impl->cancel) api.cancel_release(std::exchange(_impl->cancel, nullptr));
    _impl->batch.reset();
    _impl->schema.reset();
    _impl->client.reset();
}
} // namespace starrocks
