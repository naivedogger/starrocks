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

#include "connector/connector.h"
#include "connector/data_source_provider.h"
#include "gen_cpp/PlanNodes_types.h"

namespace starrocks::connector {

class FlussDataSource;

class FlussDataSourceProvider final : public DataSourceProvider {
public:
    ~FlussDataSourceProvider() override = default;

    FlussDataSourceProvider(ConnectorScanNode* scan_node, const TPlanNode& plan_node);

    DataSourcePtr create_data_source(const TScanRange& scan_range) override;

    bool insert_local_exchange_operator() const override { return true; }
    bool accept_empty_scan_ranges() const override { return false; }

    const TupleDescriptor* tuple_descriptor(RuntimeState* state) const override;

private:
    friend class FlussDataSource;

    ConnectorScanNode* _scan_node = nullptr;
    TFlussScanNode _fluss_scan_node;
};

} // namespace starrocks::connector
