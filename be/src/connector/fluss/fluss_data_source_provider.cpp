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

#include "connector/fluss/fluss_data_source_provider.h"

#include "connector/fluss/fluss_data_source.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"

namespace starrocks::connector {

FlussDataSourceProvider::FlussDataSourceProvider(ConnectorScanNode* scan_node, const TPlanNode& plan_node)
        : _scan_node(scan_node), _fluss_scan_node(plan_node.fluss_scan_node) {}

DataSourcePtr FlussDataSourceProvider::create_data_source(const TScanRange& scan_range) {
    return std::make_unique<FlussDataSource>(this, scan_range);
}

const TupleDescriptor* FlussDataSourceProvider::tuple_descriptor(RuntimeState* state) const {
    return state->desc_tbl().get_tuple_descriptor(_fluss_scan_node.tuple_id);
}

} // namespace starrocks::connector
