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

#include "connector/fluss/fluss_connector.h"

#include <arrow/api.h>
#include <fluss/fluss.hpp>
#include <gtest/gtest.h>
#include <unistd.h>

#include <cstdlib>
#include <memory>
#include <string>
#include <vector>

#include "column/chunk.h"
#include "common/config_exec_fwd.h"
#include "common/config_metrics_fwd.h"
#include "common/object_pool.h"
#include "connector/connector.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"

namespace starrocks::connector {

class FlussConnectorTest : public ::testing::Test {
public:
    void SetUp() override {
        config::enable_system_metrics = false;
        config::enable_metric_calculator = false;

        TUniqueId fragment_id;
        TQueryOptions query_options;
        TQueryGlobals query_globals;
        _runtime_state = std::make_shared<RuntimeState>(fragment_id, query_options, query_globals,
                                                        static_cast<const QueryExecutionServices*>(nullptr), nullptr);
        TUniqueId id;
        _runtime_state->init_mem_trackers(id);
        _pool = _runtime_state->obj_pool();
    }

protected:
    void _create_desc_tbl() {
        TDescriptorTableBuilder desc_tbl_builder;
        TTupleDescriptorBuilder tuple_desc_builder;
        TSlotDescriptorBuilder slot_desc_builder;
        slot_desc_builder.type(TYPE_INT).nullable(true).column_name("c1");
        tuple_desc_builder.add_slot(slot_desc_builder.build());
        tuple_desc_builder.build(&desc_tbl_builder);

        auto thrift_tbl = desc_tbl_builder.desc_tbl();
        auto* tbl = _pool->add(new DescriptorTbl());
        auto* tuple = _pool->add(new TupleDescriptor(thrift_tbl.tupleDescriptors[0]));
        tbl->_tuple_desc_map.emplace(tuple->id(), tuple);
        for (const auto& slot_desc : thrift_tbl.slotDescriptors) {
            auto* slot = _pool->add(new SlotDescriptor(slot_desc));
            tbl->_slot_desc_map.emplace(slot->id(), slot);
            tuple->add_slot(slot);
        }
        _runtime_state->set_desc_tbl(tbl);
    }

    static void _assert_fluss_ok(const fluss::Result& result, const std::string& operation) {
        ASSERT_TRUE(result.Ok()) << operation << " failed with Fluss error " << result.error_code << ": "
                                 << result.error_message;
    }

    std::shared_ptr<RuntimeState> _runtime_state = nullptr;
    ObjectPool* _pool = nullptr;
};

TEST_F(FlussConnectorTest, ConnectorCreatesProviderForFlussScan) {
    _create_desc_tbl();

    TConnectorScanNode connector_scan_node;
    connector_scan_node.__set_connector_name(Connector::FLUSS);

    TPlanNode plan_node;
    plan_node.__set_connector_scan_node(connector_scan_node);
    TFlussScanNode fluss_scan_node;
    fluss_scan_node.__set_tuple_id(0);
    fluss_scan_node.__set_database_name("db");
    fluss_scan_node.__set_table_name("tbl");
    plan_node.__set_fluss_scan_node(fluss_scan_node);
    plan_node.__set_row_tuples({0});

    FlussConnector connector;
    ASSERT_EQ(ConnectorType::FLUSS, connector.connector_type());

    auto provider = connector.create_data_source_provider(nullptr, plan_node);
    ASSERT_NE(provider, nullptr);
    ASSERT_TRUE(provider->insert_local_exchange_operator());
    ASSERT_FALSE(provider->accept_empty_scan_ranges());
    ASSERT_EQ(_runtime_state->desc_tbl().get_tuple_descriptor(0), provider->tuple_descriptor(_runtime_state.get()));

    TScanRange scan_range;
    auto data_source = provider->create_data_source(scan_range);
    ASSERT_NE(data_source, nullptr);
    ASSERT_EQ("FlussDataSource", data_source->name());
    ASSERT_EQ(0, data_source->raw_rows_read());
    ASSERT_EQ(0, data_source->num_rows_read());
    ASSERT_EQ(0, data_source->num_bytes_read());
    ASSERT_EQ(0, data_source->cpu_time_spent());

    Status open_status = data_source->open(_runtime_state.get());
    ASSERT_TRUE(open_status.is_internal_error()) << open_status;
    ASSERT_NE(open_status.message().find("Fluss scan range is not set"), std::string::npos) << open_status;
}

TEST_F(FlussConnectorTest, LiveBatchScanRangeReadsRows) {
    const char* bootstrap_servers = std::getenv("FLUSS_BOOTSTRAP_SERVERS");
    if (bootstrap_servers == nullptr || std::string(bootstrap_servers).empty()) {
        GTEST_SKIP() << "Set FLUSS_BOOTSTRAP_SERVERS to run the live Fluss scan-range integration test";
    }

    _create_desc_tbl();

    fluss::Configuration config;
    config.bootstrap_servers = bootstrap_servers;

    fluss::Connection connection;
    _assert_fluss_ok(fluss::Connection::Create(config, connection), "Create Fluss connection");

    fluss::Admin admin;
    _assert_fluss_ok(connection.GetAdmin(admin), "Get Fluss admin");

    const std::string database_name = "fluss";
    const std::string table_name = "sr_scan_range_it_" + std::to_string(::getpid());
    fluss::DatabaseDescriptor database_descriptor;
    database_descriptor.comment = "StarRocks Fluss connector integration test database";
    _assert_fluss_ok(admin.CreateDatabase(database_name, database_descriptor, true), "Create Fluss database");

    fluss::TablePath table_path(database_name, table_name);
    _assert_fluss_ok(admin.DropTable(table_path, true), "Drop stale Fluss table");

    auto schema = fluss::Schema::NewBuilder()
                          .AddColumn("c1", fluss::DataType::Int())
                          .Build();
    auto table_descriptor = fluss::TableDescriptor::NewBuilder()
                                    .SetSchema(schema)
                                    .SetBucketCount(1)
                                    .SetBucketKeys({"c1"})
                                    .SetProperty("table.replication.factor", "1")
                                    .Build();
    _assert_fluss_ok(admin.CreateTable(table_path, table_descriptor, false), "Create Fluss table");

    fluss::Table table;
    _assert_fluss_ok(connection.GetTable(table_path, table), "Get Fluss table");
    int64_t table_id = table.GetTableInfo().table_id;

    fluss::AppendWriter writer;
    _assert_fluss_ok(table.NewAppend().CreateWriter(writer), "Create Fluss append writer");
    arrow::Int32Builder c1_builder;
    ASSERT_TRUE(c1_builder.AppendValues({10, 20, 30}).ok());
    auto array_result = c1_builder.Finish();
    ASSERT_TRUE(array_result.ok()) << array_result.status().ToString();
    auto batch = arrow::RecordBatch::Make(
            arrow::schema({arrow::field("c1", arrow::int32())}), 3, {*array_result});
    _assert_fluss_ok(writer.AppendArrowBatch(batch), "Append Fluss Arrow batch");
    _assert_fluss_ok(writer.Flush(), "Flush Fluss append writer");

    TConnectorScanNode connector_scan_node;
    connector_scan_node.__set_connector_name(Connector::FLUSS);

    TFlussScanNode fluss_scan_node;
    fluss_scan_node.__set_tuple_id(0);
    fluss_scan_node.__set_database_name(database_name);
    fluss_scan_node.__set_table_name(table_name);
    fluss_scan_node.__set_bootstrap_servers(bootstrap_servers);
    fluss_scan_node.__set_table_id(table_id);
    fluss_scan_node.__set_num_buckets(1);
    fluss_scan_node.__set_scan_mode("batch");
    fluss_scan_node.__set_projected_columns({"c1"});

    TPlanNode plan_node;
    plan_node.__set_connector_scan_node(connector_scan_node);
    plan_node.__set_fluss_scan_node(fluss_scan_node);
    plan_node.__set_row_tuples({0});

    FlussConnector connector;
    auto provider = connector.create_data_source_provider(nullptr, plan_node);
    ASSERT_NE(provider, nullptr);

    TFlussScanRange fluss_scan_range;
    fluss_scan_range.__set_bootstrap_servers(bootstrap_servers);
    fluss_scan_range.__set_database_name(database_name);
    fluss_scan_range.__set_table_name(table_name);
    fluss_scan_range.__set_table_id(table_id);
    fluss_scan_range.__set_bucket_id(0);
    fluss_scan_range.__set_projected_columns({"c1"});
    fluss_scan_range.__set_scan_mode("batch");

    TScanRange scan_range;
    scan_range.__set_fluss_scan_range(fluss_scan_range);
    auto data_source = provider->create_data_source(scan_range);
    ASSERT_NE(data_source, nullptr);

    Status status = data_source->open(_runtime_state.get());
    ASSERT_TRUE(status.ok()) << status;

    std::vector<int32_t> values;
    while (true) {
        ChunkPtr chunk;
        status = data_source->get_next(_runtime_state.get(), &chunk);
        if (status.is_end_of_file()) {
            break;
        }
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_NE(chunk, nullptr);
        auto c1 = chunk->get_column_by_slot_id(0);
        ASSERT_NE(c1, nullptr);
        for (size_t row = 0; row < chunk->num_rows(); ++row) {
            values.push_back(c1->get(row).get_int32());
        }
    }
    data_source->close(_runtime_state.get());

    EXPECT_EQ(values, (std::vector<int32_t>{10, 20, 30}));

    _assert_fluss_ok(admin.DropTable(table_path, true), "Drop Fluss table");
}

} // namespace starrocks::connector
