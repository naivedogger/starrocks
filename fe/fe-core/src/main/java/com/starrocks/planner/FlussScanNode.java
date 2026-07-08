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

package com.starrocks.planner;

import com.google.common.base.MoreObjects;
import com.starrocks.catalog.FlussTable;
import com.starrocks.connector.fluss.FlussConfig;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TFlussScanNode;
import com.starrocks.thrift.TFlussScanRange;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPlanNodeType;
import com.starrocks.thrift.TScanRange;
import com.starrocks.thrift.TScanRangeLocation;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.warehouse.cngroup.ComputeResource;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

public class FlussScanNode extends ScanNode {
    private static final long EARLIEST_OFFSET = -2L;

    private final FlussTable table;
    private final List<TScanRangeLocations> scanRangeLocations = new ArrayList<>();

    public FlussScanNode(PlanNodeId id, TupleDescriptor desc, ComputeResource computeResource) {
        super(id, desc, "SCAN FLUSS");
        this.table = (FlussTable) desc.getTable();
        this.computeResource = computeResource;
    }

    public void setupScanRangeLocations() {
        if (!scanRangeLocations.isEmpty()) {
            return;
        }

        List<ComputeNode> nodes = LoadScanNode.getAvailableComputeNodes(computeResource);
        if (nodes.isEmpty()) {
            return;
        }

        int buckets = Math.max(table.getNumBuckets(), 1);
        List<Long> partitionIds = table.getPartitionIds();
        if (partitionIds.isEmpty()) {
            for (int bucket = 0; bucket < buckets; bucket++) {
                addScanRange(nodes, bucket, null, scanRangeLocations.size());
            }
        } else {
            for (Long partitionId : partitionIds) {
                for (int bucket = 0; bucket < buckets; bucket++) {
                    addScanRange(nodes, bucket, partitionId, scanRangeLocations.size());
                }
            }
        }
    }

    @Override
    public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
        if (scanRangeLocations.isEmpty()) {
            setupScanRangeLocations();
        }
        return scanRangeLocations;
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        msg.node_type = TPlanNodeType.FLUSS_SCAN_NODE;

        TFlussScanNode flussScanNode = new TFlussScanNode();
        flussScanNode.setTuple_id(desc.getId().asInt());
        flussScanNode.setDatabase_name(table.getCatalogDBName());
        flussScanNode.setTable_name(table.getCatalogTableName());
        flussScanNode.setBootstrap_servers(table.getBootstrapServers());
        flussScanNode.setProjected_columns(projectedColumns());
        if (limit > 0) {
            flussScanNode.setLimit((int) Math.min(limit, Integer.MAX_VALUE));
        }
        flussScanNode.setIs_changelog(table.isChangelog());
        flussScanNode.setFluss_properties(table.getProperties());
        flussScanNode.setTable_id(table.getFlussTableId());
        flussScanNode.setNum_buckets(table.getNumBuckets());
        flussScanNode.setScan_mode(normalizedScanMode());
        setSecurityOptions(flussScanNode);
        msg.fluss_scan_node = flussScanNode;

        setConnectorCatalogType(msg);
    }

    @Override
    protected String debugString() {
        return MoreObjects.toStringHelper(this)
                .addValue(super.debugString())
                .add("table", table.getName())
                .add("db", table.getCatalogDBName())
                .add("buckets", table.getNumBuckets())
                .toString();
    }

    @Override
    protected String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        StringBuilder output = new StringBuilder();
        output.append(prefix).append("TABLE: ").append(table.getName()).append("\n");
        output.append(prefix).append("DATABASE: ").append(table.getCatalogDBName()).append("\n");
        output.append(prefix).append("TABLE ID: ").append(table.getFlussTableId()).append("\n");
        output.append(prefix).append("BUCKETS: ").append(table.getNumBuckets()).append("\n");
        output.append(prefix).append("SCAN MODE: ").append(normalizedScanMode()).append("\n");
        output.append(prefix).append("PARTITIONS: ").append(table.getPartitionIds().size()).append("\n");
        output.append(prefix).append("PREDICATES: ").append(getExplainString(conjuncts)).append("\n");
        return output.toString();
    }

    @Override
    public boolean canUseRuntimeAdaptiveDop() {
        return true;
    }

    private void addScanRange(List<ComputeNode> nodes, int bucket, Long partitionId, int index) {
        TScanRangeLocations locations = new TScanRangeLocations();
        ComputeNode node = nodes.get(index % nodes.size());
        TScanRangeLocation location = new TScanRangeLocation();
        location.setBackend_id(node.getId());
        location.setServer(new TNetworkAddress(node.getHost(), node.getBePort()));
        locations.addToLocations(location);

        TFlussScanRange flussRange = new TFlussScanRange();
        flussRange.setBootstrap_servers(table.getBootstrapServers());
        flussRange.setDatabase_name(table.getCatalogDBName());
        flussRange.setTable_name(table.getCatalogTableName());
        flussRange.setTable_id(table.getFlussTableId());
        flussRange.setBucket_id(bucket);
        if (partitionId != null) {
            flussRange.setPartition_id(partitionId);
        }
        flussRange.setProjected_columns(projectedColumns());
        if (limit > 0) {
            flussRange.setLimit((int) Math.min(limit, Integer.MAX_VALUE));
        }
        flussRange.setIs_changelog(table.isChangelog());
        flussRange.setScan_mode(normalizedScanMode());
        flussRange.setFluss_properties(table.getProperties());
        if (FlussConfig.SCAN_MODE_LOG.equals(normalizedScanMode())) {
            flussRange.setStart_offset(EARLIEST_OFFSET);
        }
        setSecurityOptions(flussRange);

        TScanRange scanRange = new TScanRange();
        scanRange.setFluss_scan_range(flussRange);
        locations.setScan_range(scanRange);
        scanRangeLocations.add(locations);
    }

    private List<String> projectedColumns() {
        return desc.getSlots().stream()
                .filter(SlotDescriptor::isMaterialized)
                .filter(slot -> slot.getColumn() != null)
                .map(slot -> slot.getColumn().getName())
                .collect(Collectors.toList());
    }

    private String normalizedScanMode() {
        String mode = table.getScanMode();
        if (mode == null || mode.isEmpty()) {
            return FlussConfig.SCAN_MODE_BATCH;
        }
        return mode.toLowerCase(Locale.ROOT);
    }

    private void setSecurityOptions(TFlussScanNode flussScanNode) {
        String securityProtocol = table.getProperties().get(FlussConfig.SECURITY_PROTOCOL);
        String saslUsername = table.getProperties().get(FlussConfig.SASL_USERNAME);
        String saslPassword = table.getProperties().get(FlussConfig.SASL_PASSWORD);
        if (securityProtocol != null && !securityProtocol.isEmpty()) {
            flussScanNode.setSecurity_protocol(securityProtocol);
        }
        if (saslUsername != null && !saslUsername.isEmpty()) {
            flussScanNode.setSasl_username(saslUsername);
        }
        if (saslPassword != null && !saslPassword.isEmpty()) {
            flussScanNode.setSasl_password(saslPassword);
        }
    }

    private void setSecurityOptions(TFlussScanRange flussRange) {
        String securityProtocol = table.getProperties().get(FlussConfig.SECURITY_PROTOCOL);
        String saslUsername = table.getProperties().get(FlussConfig.SASL_USERNAME);
        String saslPassword = table.getProperties().get(FlussConfig.SASL_PASSWORD);
        if (securityProtocol != null && !securityProtocol.isEmpty()) {
            flussRange.setSecurity_protocol(securityProtocol);
        }
        if (saslUsername != null && !saslUsername.isEmpty()) {
            flussRange.setSasl_username(saslUsername);
        }
        if (saslPassword != null && !saslPassword.isEmpty()) {
            flussRange.setSasl_password(saslPassword);
        }
    }
}
