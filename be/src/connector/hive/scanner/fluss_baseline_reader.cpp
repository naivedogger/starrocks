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

#include "connector/hive/scanner/fluss_baseline_reader.h"

#include <arrow/c/bridge.h>
#include <arrow/memory_pool.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>

#include "column/arrow/record_batch_converter.h"
#include "column/arrow/type_to_arrow_converter.h"
#include "connector/hive/scanner/hdfs_scanner_parquet.h"
#include "runtime/chunk_helper.h"
#include "runtime/current_thread.h"
#include "runtime/runtime_state.h"

namespace starrocks {
namespace {
class BaselineReader final : public arrow::RecordBatchReader {
public:
    BaselineReader(RuntimeState* state, const HdfsScannerContext& outer, Status* failure)
            : _state(state), _outer(outer), _failure(failure) {}
    ~BaselineReader() override { close_file(); }

    Status init() {
        _deletion_ranges = ADD_COUNTER(_outer.profile.runtime_profile, "FlussBaselineDeletionRanges", TUnit::UNIT);
        const auto& task = _outer.scan_range->fluss_bucket_task;
        if (!task.__isset.baseline_slots || task.baseline_slots.empty()) {
            return Status::InvalidArgument("Native PK baseline requires its complete column schema");
        }
        TDescriptorTable table;
        TTupleDescriptor tuple;
        tuple.__set_id(0);
        tuple.__set_byteSize(0);
        tuple.__set_numNullBytes(0);
        table.__set_tupleDescriptors({tuple});
        table.__set_slotDescriptors(task.baseline_slots);
        DescriptorTbl* descriptors = nullptr;
        RETURN_IF_ERROR(DescriptorTbl::create(_state, &_pool, table, &descriptors, _state->chunk_size()));
        _tuple = descriptors->get_tuple_descriptor(0);
        std::vector<std::shared_ptr<arrow::Field>> fields;
        for (auto* slot : _tuple->slots()) {
            _types.emplace_back(slot->type());
            std::shared_ptr<arrow::Field> field;
            RETURN_IF_ERROR(
                    convert_to_arrow_field(slot->type(), std::string(slot->col_name()), slot->is_nullable(), &field));
            fields.emplace_back(std::move(field));
        }
        _schema = arrow::schema(std::move(fields));
        return Status::OK();
    }

    std::shared_ptr<arrow::Schema> schema() const override { return _schema; }
    arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(_state->query_mem_tracker_ptr().get());
        out->reset();
        Status status;
        // This callback is invoked through Rust's Arrow C stream. Exceptions
        // must become a scan error before crossing that ABI boundary.
        try {
            status = [&]() -> Status { TRY_CATCH_BAD_ALLOC(return read_next(out)); }();
        } catch (const std::exception& e) {
            status = Status::InternalError(e.what());
        } catch (...) {
            status = Status::InternalError("Unknown native Fluss baseline exception");
        }
        if (status.ok()) return arrow::Status::OK();
        *_failure = status;
        if (status.is_cancelled()) return arrow::Status::Cancelled(status.to_string());
        if (status.is_mem_limit_exceeded()) return arrow::Status::OutOfMemory(status.to_string());
        return arrow::Status::IOError(status.to_string());
    }

private:
    Status read_next(std::shared_ptr<arrow::RecordBatch>* out) {
        const auto& files = _outer.scan_range->fluss_bucket_task.baseline_files;
        while (true) {
            RETURN_IF_CANCELLED(_state);
            RETURN_IF_ERROR(_state->check_query_state("Fluss PK native baseline"));
            if (!_scanner) {
                if (_next == files.size()) return Status::OK();
                const auto& file = files[_next++];
                if (!file.__isset.path || !file.__isset.offset || !file.__isset.length || !file.__isset.file_length ||
                    !file.__isset.format || file.format != THdfsFileFormat::PARQUET) {
                    return Status::InvalidArgument("Incomplete native PK Parquet range");
                }
                _range = {};
                _range.__set_full_path(file.path);
                _range.__set_offset(file.offset);
                _range.__set_length(file.length);
                _range.__set_file_length(file.file_length);
                _range.__set_file_format(file.format);
                _context = std::make_unique<HdfsScannerContext>();
                _context->scan_range = &_range;
                _context->file_path = file.path;
                _context->file_size = file.file_length;
                _context->fs = _outer.fs;
                _context->datacache_options = _outer.datacache_options;
                _context->table_location = _outer.table_location;
                _context->hive_table = _outer.hive_table;
                _context->tuple_desc = _tuple;
                _context->obj_pool = &_pool;
                _context->profile = _outer.profile;
                _context->hive_column_names = _outer.hive_column_names;
                _context->format_scan_context.lazy_column_coalesce_counter =
                        _outer.format_scan_context.lazy_column_coalesce_counter;
                _context->format_scan_context.options = _outer.format_scan_context.options;
                auto& options = _context->format_scan_context.options;
                options.use_count_opt = false;
                options.use_min_max_opt = false;
                options.can_use_any_column = false;
                options.use_partition_column_value_only = false;
                options.enable_split_tasks = false;
                options.enable_dynamic_prune_scan_range = false;
                // No query predicates or runtime filters: mutable values must
                // reach reconciliation before the final scan evaluates them.
                for (auto* slot : _tuple->slots()) {
                    _context->materialize_index_in_chunk.push_back(_context->materialize_slots.size());
                    _context->materialize_slots.push_back(slot);
                }
                if (file.__isset.deletion_file) {
                    _context->table_specific.paimon_deletion_file =
                            std::make_shared<TPaimonDeletionFile>(file.deletion_file);
                }
                _scanner = std::make_unique<HdfsParquetScanner>();
                RETURN_IF_ERROR(_scanner->init(_state, _context.get()));
                RETURN_IF_ERROR(_scanner->open(_state));
                if (file.__isset.deletion_file) COUNTER_UPDATE(_deletion_ranges, 1);
            }
            ChunkPtr chunk;
            ASSIGN_OR_RETURN(chunk, RuntimeChunkHelper::new_chunk_checked(*_tuple, _state->chunk_size()));
            auto status = _scanner->get_next(_state, &chunk);
            if (status.is_end_of_file()) {
                close_file();
                continue;
            }
            RETURN_IF_ERROR(status);
            if (chunk->num_rows() == 0) continue;
            // Exported Arrow buffers are retained and charged by the Rust overlay;
            // the scanner's own columns and I/O buffers remain query-accounted.
            MemTracker* process = _state->query_mem_tracker_ptr().get();
            while (process->parent()) process = process->parent();
            SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(process);
            return convert_columns_to_arrow_batch(chunk->num_rows(), chunk->columns(), arrow::default_memory_pool(),
                                                  _types.data(), _schema, out);
        }
    }

    void close_file() {
        if (_scanner) _scanner->close();
        _scanner.reset();
        _context.reset();
    }

    RuntimeState* _state;
    const HdfsScannerContext& _outer;
    Status* _failure;
    ObjectPool _pool;
    const TupleDescriptor* _tuple = nullptr;
    std::vector<TypeDescriptor> _types;
    std::shared_ptr<arrow::Schema> _schema;
    RuntimeProfile::Counter* _deletion_ranges = nullptr;
    size_t _next = 0;
    THdfsScanRange _range;
    std::unique_ptr<HdfsScannerContext> _context;
    std::unique_ptr<HdfsScanner> _scanner;
};
} // namespace

Status export_fluss_baseline(RuntimeState* state, const HdfsScannerContext& outer, ArrowArrayStream* out,
                             Status* failure) {
    auto tracker = state->query_mem_tracker_ptr();
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(tracker.get());
    auto reader = std::shared_ptr<BaselineReader>(new BaselineReader(state, outer, failure),
                                                  [tracker](BaselineReader* reader) {
                                                      SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(tracker.get());
                                                      delete reader;
                                                  });
    RETURN_IF_ERROR(reader->init());
    auto status = arrow::ExportRecordBatchReader(reader, out);
    return status.ok() ? Status::OK() : Status::InternalError(status.ToString());
}
} // namespace starrocks
