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

package com.starrocks.catalog;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.thrift.TTableType;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class FlussTable extends Table {
    private final String catalogName;
    private final String databaseName;
    private final String tableName;
    private final String bootstrapServers;
    private final long flussTableId;
    private final int numBuckets;
    private final List<String> partitionColumnNames;
    private final List<String> primaryKeyColumnNames;
    private final List<Long> partitionIds;
    private final String scanMode;
    private final boolean changelog;
    private final Map<String, String> properties;

    public FlussTable(long id, String catalogName, String databaseName, String tableName, List<Column> schema,
                      String bootstrapServers, long flussTableId, int numBuckets,
                      List<String> partitionColumnNames, List<String> primaryKeyColumnNames,
                      List<Long> partitionIds, String scanMode, boolean changelog,
                      Map<String, String> properties) {
        super(id, tableName, TableType.FLUSS, schema);
        this.catalogName = catalogName;
        this.databaseName = databaseName;
        this.tableName = tableName;
        this.bootstrapServers = bootstrapServers;
        this.flussTableId = flussTableId;
        this.numBuckets = numBuckets;
        this.partitionColumnNames = ImmutableList.copyOf(partitionColumnNames);
        this.primaryKeyColumnNames = ImmutableList.copyOf(primaryKeyColumnNames);
        this.partitionIds = ImmutableList.copyOf(partitionIds);
        this.scanMode = scanMode;
        this.changelog = changelog;
        this.properties = ImmutableMap.copyOf(properties);
    }

    @Override
    public String getCatalogName() {
        return catalogName;
    }

    @Override
    public String getCatalogDBName() {
        return databaseName;
    }

    @Override
    public String getCatalogTableName() {
        return tableName;
    }

    public String getBootstrapServers() {
        return bootstrapServers;
    }

    public long getFlussTableId() {
        return flussTableId;
    }

    public int getNumBuckets() {
        return numBuckets;
    }

    public List<String> getPrimaryKeyColumnNames() {
        return primaryKeyColumnNames;
    }

    public List<Long> getPartitionIds() {
        return partitionIds;
    }

    public String getScanMode() {
        return scanMode;
    }

    public boolean isChangelog() {
        return changelog;
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    @Override
    public List<Column> getPartitionColumns() {
        return partitionColumnNames.stream()
                .map(this::getColumn)
                .collect(Collectors.toList());
    }

    @Override
    public List<String> getPartitionColumnNames() {
        return partitionColumnNames;
    }

    @Override
    public boolean isPartitioned() {
        return !partitionColumnNames.isEmpty();
    }

    @Override
    public boolean isUnPartitioned() {
        return partitionColumnNames.isEmpty();
    }

    @Override
    public TTableDescriptor toThrift(List<DescriptorTable.ReferencedPartitionInfo> partitions) {
        return new TTableDescriptor(getId(), TTableType.FLUSS_TABLE, fullSchema.size(), 0, tableName, databaseName);
    }

    @Override
    public boolean isSupported() {
        return true;
    }
}
