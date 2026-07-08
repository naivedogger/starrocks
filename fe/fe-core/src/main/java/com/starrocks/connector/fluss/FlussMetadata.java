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

package com.starrocks.connector.fluss;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.FlussTable;
import com.starrocks.catalog.Table;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.qe.ConnectContext;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.DatabaseNotExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static com.starrocks.connector.ConnectorTableId.CONNECTOR_ID_GENERATOR;

public class FlussMetadata implements ConnectorMetadata, AutoCloseable {
    private final String catalogName;
    private final FlussConfig config;
    private final Connection connection;

    public FlussMetadata(String catalogName, FlussConfig config) {
        this.catalogName = catalogName;
        this.config = config;
        validateConfig(config);
        this.connection = ConnectionFactory.createConnection(toFlussConfiguration(config));
    }

    @Override
    public Table.TableType getTableType() {
        return Table.TableType.FLUSS;
    }

    @Override
    public List<String> listDbNames(ConnectContext context) {
        try (Admin admin = connection.getAdmin()) {
            return await(admin.listDatabases());
        } catch (Exception e) {
            throw toConnectorException("Failed to list Fluss databases", e);
        }
    }

    @Override
    public Database getDb(ConnectContext context, String dbName) {
        try (Admin admin = connection.getAdmin()) {
            if (!await(admin.databaseExists(dbName))) {
                return null;
            }
            Database db = new Database(CONNECTOR_ID_GENERATOR.getNextId().asLong(), dbName);
            db.setCatalogName(catalogName);
            return db;
        } catch (Exception e) {
            Throwable cause = rootCause(e);
            if (cause instanceof DatabaseNotExistException) {
                return null;
            }
            throw toConnectorException("Failed to get Fluss database: " + dbName, e);
        }
    }

    @Override
    public List<String> listTableNames(ConnectContext context, String dbName) {
        try (Admin admin = connection.getAdmin()) {
            return await(admin.listTables(dbName));
        } catch (Exception e) {
            Throwable cause = rootCause(e);
            if (cause instanceof DatabaseNotExistException) {
                return ImmutableList.of();
            }
            throw toConnectorException("Failed to list Fluss tables in database: " + dbName, e);
        }
    }

    @Override
    public Table getTable(ConnectContext context, String dbName, String tblName) {
        TablePath tablePath = TablePath.of(dbName, tblName);
        try (Admin admin = connection.getAdmin()) {
            TableInfo tableInfo = await(admin.getTableInfo(tablePath));
            List<PartitionInfo> partitions = tableInfo.isPartitioned()
                    ? await(admin.listPartitionInfos(tablePath)) : ImmutableList.of();
            return toFlussTable(tableInfo, partitions);
        } catch (Exception e) {
            Throwable cause = rootCause(e);
            if (cause instanceof TableNotExistException || cause instanceof DatabaseNotExistException) {
                return null;
            }
            throw toConnectorException("Failed to get Fluss table: " + dbName + "." + tblName, e);
        }
    }

    @Override
    public List<String> listPartitionNames(String databaseName, String tableName,
                                           ConnectorMetadataRequestContext requestContext) {
        TablePath tablePath = TablePath.of(databaseName, tableName);
        try (Admin admin = connection.getAdmin()) {
            return await(admin.listPartitionInfos(tablePath)).stream()
                    .map(PartitionInfo::getPartitionName)
                    .collect(Collectors.toList());
        } catch (Exception e) {
            Throwable cause = rootCause(e);
            if (cause instanceof TableNotExistException || cause instanceof DatabaseNotExistException) {
                return ImmutableList.of();
            }
            throw toConnectorException("Failed to list Fluss partitions for: " + databaseName + "." + tableName, e);
        }
    }

    @Override
    public void close() {
        try {
            connection.close();
        } catch (Exception e) {
            throw toConnectorException("Failed to close Fluss connection", e);
        }
    }

    private FlussTable toFlussTable(TableInfo tableInfo, List<PartitionInfo> partitions) {
        Schema schema = tableInfo.getSchema();
        List<Column> columns = Lists.newArrayListWithCapacity(schema.getColumns().size());
        for (Schema.Column column : schema.getColumns()) {
            columns.add(new Column(
                    column.getName(),
                    FlussTypeConverter.toStarRocksType(column.getDataType()),
                    column.getDataType().isNullable(),
                    column.getComment().orElse("")));
        }

        List<Long> partitionIds = partitions.stream()
                .map(PartitionInfo::getPartitionId)
                .collect(Collectors.toList());

        TablePath tablePath = tableInfo.getTablePath();
        return new FlussTable(
                CONNECTOR_ID_GENERATOR.getNextId().asLong(),
                catalogName,
                tablePath.getDatabaseName(),
                tablePath.getTableName(),
                columns,
                config.getBootstrapServers(),
                tableInfo.getTableId(),
                tableInfo.getNumBuckets(),
                tableInfo.getPartitionKeys(),
                tableInfo.getPrimaryKeys(),
                partitionIds,
                config.getScanMode(),
                config.isScanChangelog(),
                flussProperties());
    }

    private Map<String, String> flussProperties() {
        return config.getProperties() == null ? new HashMap<>() : new HashMap<>(config.getProperties());
    }

    private <T> T await(CompletableFuture<T> future)
            throws ExecutionException, InterruptedException, TimeoutException {
        return future.get(config.getMetadataTimeoutMs(), TimeUnit.MILLISECONDS);
    }

    private static void validateConfig(FlussConfig config) {
        if (config == null || Strings.isNullOrEmpty(config.getBootstrapServers())) {
            throw new StarRocksConnectorException(
                    "Fluss catalog requires property '%s'", FlussConfig.BOOTSTRAP_SERVERS);
        }
        if (!FlussConfig.SCAN_MODE_BATCH.equalsIgnoreCase(config.getScanMode())
                && !FlussConfig.SCAN_MODE_LOG.equalsIgnoreCase(config.getScanMode())) {
            throw new StarRocksConnectorException(
                    "Unsupported Fluss scan mode '%s', expected '%s' or '%s'",
                    config.getScanMode(), FlussConfig.SCAN_MODE_BATCH, FlussConfig.SCAN_MODE_LOG);
        }
    }

    private static Configuration toFlussConfiguration(FlussConfig config) {
        Map<String, String> properties = config.getProperties() == null
                ? new HashMap<>() : new HashMap<>(config.getProperties());
        properties.put(FlussConfig.BOOTSTRAP_SERVERS, config.getBootstrapServers());
        return Configuration.fromMap(properties);
    }

    private static StarRocksConnectorException toConnectorException(String message, Exception e) {
        Throwable cause = rootCause(e);
        return new StarRocksConnectorException(message + ": " + cause.getMessage(), cause);
    }

    private static Throwable rootCause(Throwable throwable) {
        Throwable current = throwable;
        while (current instanceof ExecutionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
