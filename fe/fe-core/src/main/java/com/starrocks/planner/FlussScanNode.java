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
import com.google.common.base.Preconditions;
import com.starrocks.catalog.FlussTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.connector.CatalogConnector;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.fluss.FlussRemoteFileDesc;
import com.starrocks.connector.fluss.FlussSplitsInfo;
import com.starrocks.connector.paimon.PaimonReaderSelector;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.plan.HDFSScanNodePredicates;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TFlussAppendTask;
import com.starrocks.thrift.TFlussBucketTask;
import com.starrocks.thrift.TFlussLakeFile;
import com.starrocks.thrift.TSlotDescriptor;
import com.starrocks.thrift.TFlussLogRange;
import com.starrocks.thrift.THdfsFileFormat;
import com.starrocks.thrift.THdfsScanNode;
import com.starrocks.thrift.THdfsScanRange;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPlanNodeType;
import com.starrocks.thrift.TScanRange;
import com.starrocks.thrift.TScanRangeLocation;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.type.Type;
import org.apache.fluss.flink.lake.split.LakeSnapshotAndFlussLogSplit;
import org.apache.fluss.flink.lake.split.LakeSnapshotSplit;
import org.apache.fluss.flink.source.split.LogSplit;
import org.apache.fluss.flink.source.split.SourceSplitBase;
import org.apache.fluss.flink.source.split.SourceSplitSerializer;
import org.apache.fluss.flink.utils.DataLakeUtils;
import org.apache.fluss.lake.paimon.source.PaimonLakeSource;
import org.apache.fluss.lake.paimon.source.PaimonSplit;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.metadata.LakeTableUtil;
import org.apache.fluss.metadata.TablePath;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.RawFile;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.HashMap;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.starrocks.common.profile.Tracers.Module.EXTERNAL;
import static com.starrocks.thrift.TExplainLevel.VERBOSE;
import static java.nio.charset.StandardCharsets.UTF_8;

public class FlussScanNode extends ScanNode {
    private static final Logger LOG = LogManager.getLogger(FlussScanNode.class);
    private final FlussTable flussTable;
    private final HDFSScanNodePredicates scanNodePredicates = new HDFSScanNodePredicates();
    private final List<TScanRangeLocations> scanRangeLocationsList = new ArrayList<>();
    private CloudConfiguration cloudConfiguration = null;

    public FlussScanNode(PlanNodeId id, TupleDescriptor desc, String planNodeName) {
        super(id, desc, planNodeName);
        this.flussTable = (FlussTable) desc.getTable();
        setupCloudCredential();
    }

    public HDFSScanNodePredicates getScanNodePredicates() {
        return scanNodePredicates;
    }

    public FlussTable getFlussTable() {
        return flussTable;
    }

    private void setupCloudCredential() {
        String catalog = flussTable.getCatalogName();
        CatalogConnector connector = GlobalStateMgr.getCurrentState().getConnectorMgr().getConnector(catalog);
        Preconditions.checkState(connector != null,
                String.format("connector of catalog %s should not be null", catalog));
        cloudConfiguration = connector.getMetadata().getCloudConfiguration();
        Preconditions.checkState(cloudConfiguration != null,
                String.format("cloudConfiguration of catalog %s should not be null", catalog));
    }

    @Override
    protected String debugString() {
        MoreObjects.ToStringHelper helper = MoreObjects.toStringHelper(this);
        helper.addValue(super.debugString());
        helper.addValue("flussTable=" + flussTable.getName());
        return helper.toString();
    }

    @Override
    public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
        return scanRangeLocationsList;
    }

    public void setupScanRangeLocations(TupleDescriptor tupleDescriptor, ScalarOperator predicate,
                                        long limit) throws IOException {
        List<String> fieldNames =
                tupleDescriptor.getSlots().stream().map(s -> s.getColumn().getName()).collect(Collectors.toList());
        GetRemoteFilesParams.Builder paramsBuilder = GetRemoteFilesParams.newBuilder()
                .setPredicate(predicate)
                .setFieldNames(fieldNames)
                .setLimit(limit);
        List<PartitionKey> partitionKeys = new ArrayList<>();
        if (!flussTable.isUnPartitioned()) {
            for (long partitionId : scanNodePredicates.getSelectedPartitionIds()) {
                PartitionKey partitionKey = scanNodePredicates.getIdToPartitionKey().get(partitionId);
                partitionKeys.add(partitionKey);
            }
            paramsBuilder.setPartitionKeys(partitionKeys);
        }
        GetRemoteFilesParams params = paramsBuilder.build();
        List<RemoteFileInfo> fileInfos;
        try (Timer ignored = Tracers.watchScope(EXTERNAL,
                flussTable.getCatalogTableName() + ".getFlussRemoteFileInfos")) {
            fileInfos = GlobalStateMgr.getCurrentState().getMetadataMgr().getRemoteFiles(flussTable, params);
        }

        FlussRemoteFileDesc remoteFileDesc = (FlussRemoteFileDesc) fileInfos.get(0).getFiles().get(0);
        FlussSplitsInfo flussSplitsInfo = remoteFileDesc.getFlussSplitsInfo();
        List<SourceSplitBase> splits = flussSplitsInfo.getFlussSplits();

        if (splits.isEmpty()) {
            LOG.warn("There is no fluss splits on {}.{} and predicate: [{}]",
                    flussTable.getCatalogDBName(), flussTable.getCatalogTableName(), predicate);
            return;
        }

        if (Boolean.parseBoolean(flussTable.buildRuntimeConf().toMap().getOrDefault("native.pk.enabled", "false"))
                && flussTable.getTableInfo().hasPrimaryKey()) {
            addNativePkRanges(splits);
            traceReaderMetrics();
            return;
        }
        if (!flussTable.getTableInfo().hasPrimaryKey()
                && Boolean.parseBoolean(flussTable.buildRuntimeConf().toMap().getOrDefault("native.append.enabled", "false"))) {
            addNativeAppendRanges(splits);
            traceReaderMetrics();
            return;
        }
        String predicateInfo = PaimonScanNode.encodeObjectToString(flussSplitsInfo.getPredicates());
        for (SourceSplitBase split : splits) {
            addSplitScanRangeLocations(split, predicateInfo);
        }
        traceReaderMetrics();
    }

    private void addNativePkRanges(List<SourceSplitBase> splits) throws IOException {
        Preconditions.checkArgument(flussTable.isUnPartitioned(),
                "Native PK validation currently requires an unpartitioned table");
        Long snapshotId = null;
        List<TFlussLogRange> ranges = new ArrayList<>();
        Map<Integer, List<DataSplit>> lakeByBucket = new HashMap<>();
        for (SourceSplitBase split : splits) {
            Preconditions.checkArgument(split instanceof LakeSnapshotAndFlussLogSplit,
                    "Native PK read requires lake/log bucket splits");
            LakeSnapshotAndFlussLogSplit hybrid = (LakeSnapshotAndFlussLogSplit) split;
            Preconditions.checkArgument(hybrid.getStoppingOffset().isPresent(),
                    "Native PK tasks require concrete bounded offsets");
            TFlussLogRange range = new TFlussLogRange();
            range.setBucket_id(hybrid.getTableBucket().getBucket());
            range.setStart_offset(Math.max(0, hybrid.getStartingOffset()));
            range.setStop_offset(hybrid.getStoppingOffset().get());
            // Without a seam, PK recovery needs the complete log. The importer
            // verifies offset zero is still retained instead of using a truncated tail.
            range.setHas_lake_baseline(hybrid.getStartingOffset() >= 0);
            ranges.add(range);
            if (hybrid.getLakeSplits() != null) {
                for (var lake : hybrid.getLakeSplits()) {
                    Preconditions.checkArgument(lake instanceof PaimonSplit, "Native PK snapshot requires Paimon");
                    DataSplit data = ((PaimonSplit) lake).dataSplit();
                    lakeByBucket.computeIfAbsent(range.getBucket_id(), ignored -> new ArrayList<>()).add(data);
                    long id = data.snapshotId();
                    Preconditions.checkArgument(snapshotId == null || snapshotId == id, "Mixed lake snapshot ids");
                    snapshotId = id;
                }
            }
        }
        Preconditions.checkArgument(snapshotId != null, "Native PK validation requires a readable lake snapshot");
        Preconditions.checkArgument(ranges.size() == flussTable.getTableInfo().getNumBuckets(),
                "Native PK import requires complete bucket boundaries");
        Map<Integer, List<TFlussLakeFile>> nativeFiles = nativePkFiles(lakeByBucket);
        List<TSlotDescriptor> slots = new ArrayList<>();
        TupleDescriptor baseline = new TupleDescriptor(new TupleId(0));
        for (var column : flussTable.getFullSchema()) {
            SlotDescriptor slot = new SlotDescriptor(new SlotId(slots.size()), baseline);
            slot.setColumn(column);
            slot.setType(column.getType());
            slot.setIsNullable(column.isAllowNull());
            slot.setIsMaterialized(true);
            slot.setIsOutputColumn(true);
            slots.add(slot.toThrift());
        }
        for (TFlussLogRange boundary : ranges) {
            TFlussAppendTask source = newNativeAppendTask(snapshotId);
            source.setBucket_id(boundary.getBucket_id());
            THdfsScanRange range = newNativeRange();
            TFlussBucketTask task = new TFlussBucketTask().setSource(source).setLog_ranges(ranges);
            if (nativeFiles.containsKey(boundary.getBucket_id())) {
                task.setBaseline_files(nativeFiles.get(boundary.getBucket_id())).setBaseline_slots(slots);
            }
            range.setFluss_bucket_task(task);
            addNativeRange(range);
        }
    }

    private Map<Integer, List<TFlussLakeFile>> nativePkFiles(Map<Integer, List<DataSplit>> buckets) throws IOException {
        var config = flussTable.buildRuntimeConf();
        TablePath path = LakeTableUtil.resolveLakeTablePath(flussTable.getTableInfo().getTablePath(), config);
        Map<Integer, List<TFlussLakeFile>> result = new HashMap<>();
        if (buckets.values().stream().noneMatch(group -> group.stream()
                .allMatch(split -> split.convertToRawFiles().isPresent()))) {
            return result;
        }
        try (Catalog catalog = CatalogFactory.createCatalog(
                CatalogContext.create(Options.fromMap(DataLakeUtils.extractLakeCatalogProperties(config))))) {
            var table = catalog.getTable(Identifier.create(path.getDatabaseName(), path.getTableName()));
            Preconditions.checkArgument(!Boolean.parseBoolean(table.options().get("query-auth.enabled")),
                    "Native UnionRead does not support Paimon query-auth");
            PaimonReaderSelector selector = new PaimonReaderSelector(table, flussTable.getFieldNames());
            for (var entry : buckets.entrySet()) {
                if (!entry.getValue().stream().allMatch(selector::canUseStarRocksRawFile)) {
                    continue;
                }
                List<TScanRangeLocations> files = new ArrayList<>();
                for (DataSplit split : entry.getValue()) {
                    List<RawFile> raw = split.convertToRawFiles().orElseThrow();
                    var deletions = split.deletionFiles();
                    for (int i = 0; i < raw.size(); i++) {
                        PaimonRawScanRanges.addFile(files, raw.get(i), deletions.isPresent() ? deletions.get().get(i) : null);
                    }
                }
                if (files.stream().anyMatch(f -> f.getScan_range().getHdfs_scan_range().getFile_format()
                        != THdfsFileFormat.PARQUET)) {
                    continue;
                }
                List<TFlussLakeFile> baseline = new ArrayList<>();
                for (var file : files) {
                    THdfsScanRange range = file.getScan_range().getHdfs_scan_range();
                    TFlussLakeFile item = new TFlussLakeFile().setPath(range.getFull_path()).setOffset(range.getOffset())
                            .setLength(range.getLength()).setFile_length(range.getFile_length()).setFormat(range.getFile_format());
                    if (range.isSetPaimon_deletion_file()) {
                        item.setDeletion_file(range.getPaimon_deletion_file());
                    }
                    baseline.add(item);
                }
                result.put(entry.getKey(), baseline);
            }
            return result;
        } catch (Exception e) {
            throw new IOException("Failed to plan PK baseline for " + path, e);
        }
    }

    private void addNativeAppendRanges(List<SourceSplitBase> splits) throws IOException {
        Preconditions.checkArgument(!flussTable.getTableInfo().hasPrimaryKey() && flussTable.isUnPartitioned(),
                "Native append validation currently requires an unpartitioned log table");
        Long snapshotId = null;
        List<DataSplit> lakeSplits = new ArrayList<>();
        for (SourceSplitBase split : splits) {
            if (split instanceof LakeSnapshotSplit) {
                Preconditions.checkArgument(((LakeSnapshotSplit) split).getLakeSplit() instanceof PaimonSplit,
                        "Native append snapshot requires Paimon");
                long id = ((PaimonSplit) ((LakeSnapshotSplit) split).getLakeSplit()).dataSplit().snapshotId();
                Preconditions.checkArgument(snapshotId == null || snapshotId == id, "Mixed lake snapshot ids");
                snapshotId = id;
                lakeSplits.add(((PaimonSplit) ((LakeSnapshotSplit) split).getLakeSplit()).dataSplit());
            } else {
                Preconditions.checkArgument(split instanceof LogSplit, "Unsupported native append task");
                LogSplit log = (LogSplit) split;
                Preconditions.checkArgument(log.getStartingOffset() >= 0 && log.getStoppingOffset().isPresent(),
                        "Native log tasks require concrete bounded offsets");
                TFlussAppendTask task = newNativeAppendTask(-1);
                task.setBucket_id(log.getTableBucket().getBucket());
                task.setStart_offset(log.getStartingOffset());
                task.setStop_offset(log.getStoppingOffset().get());
                addNativeAppendRange(task);
            }
        }
        if (snapshotId != null && !addNativeLakeRanges(lakeSplits)) {
            addNativeAppendRange(newNativeAppendTask(snapshotId));
        }
    }

    private boolean addNativeLakeRanges(List<DataSplit> splits) throws IOException {
        var config = flussTable.buildRuntimeConf();
        TablePath path = LakeTableUtil.resolveLakeTablePath(flussTable.getTableInfo().getTablePath(), config);
        try (Catalog catalog = CatalogFactory.createCatalog(
                CatalogContext.create(Options.fromMap(DataLakeUtils.extractLakeCatalogProperties(config))))) {
            var table = catalog.getTable(Identifier.create(path.getDatabaseName(), path.getTableName()));
            Preconditions.checkArgument(!Boolean.parseBoolean(table.options().get("query-auth.enabled")),
                    "Native UnionRead does not support Paimon query-auth");
            PaimonReaderSelector selector = new PaimonReaderSelector(table, flussTable.getFieldNames());
            // A whole-snapshot fallback must never overlap raw-file tasks already added to the scan.
            if (!splits.stream().allMatch(selector::canUseStarRocksRawFile)) {
                return false;
            }
            for (DataSplit split : splits) {
                List<RawFile> files = split.convertToRawFiles().orElseThrow();
                Optional<List<DeletionFile>> deletions = split.deletionFiles();
                for (int i = 0; i < files.size(); i++) {
                    PaimonRawScanRanges.addFile(scanRangeLocationsList, files.get(i),
                            deletions.isPresent() ? deletions.get().get(i) : null);
                }
            }
            return true;
        } catch (Exception e) {
            throw new IOException("Failed to plan native Paimon files for " + path, e);
        }
    }

    private TFlussAppendTask newNativeAppendTask(long snapshotId) {
        TFlussAppendTask task = new TFlussAppendTask();
        task.setTable_id(flussTable.getTableInfo().getTableId());
        task.setSchema_id(flussTable.getTableInfo().getSchemaId());
        task.setModified_time(flussTable.getTableInfo().getModifiedTime());
        task.setSnapshot_id(snapshotId);
        task.setPartition_id(-1);
        task.setBucket_id(0);
        task.setStart_offset(0);
        task.setStop_offset(0);
        task.setRuntime_options(flussTable.buildRuntimeConf().toMap());
        return task;
    }

    private void addNativeAppendRange(TFlussAppendTask task) {
        THdfsScanRange range = newNativeRange();
        range.setFluss_append_task(task);
        addNativeRange(range);
    }

    private THdfsScanRange newNativeRange() {
        THdfsScanRange range = new THdfsScanRange();
        range.setUse_fluss_jni_reader(false);
        range.setFile_format(THdfsFileFormat.UNKNOWN);
        range.setFile_length(1);
        range.setLength(1);
        range.setRelative_path("fluss-native-" + scanRangeLocationsList.size());
        return range;
    }

    private void addNativeRange(THdfsScanRange range) {
        TScanRangeLocations locations = new TScanRangeLocations();
        locations.setScan_range(new TScanRange().setHdfs_scan_range(range));
        locations.addToLocations(new TScanRangeLocation(new TNetworkAddress("-1", -1)));
        scanRangeLocationsList.add(locations);
    }

    private void traceReaderMetrics() {
        String prefix = "Fluss.scan." + flussTable.getCatalogTableName() + ".";
        Tracers.record(EXTERNAL, prefix + "totalSplitNum", String.valueOf(scanRangeLocationsList.size()));
        long rawFiles = scanRangeLocationsList.stream().filter(range -> {
            THdfsScanRange scan = range.getScan_range().getHdfs_scan_range();
            return !scan.isUse_fluss_jni_reader() && !scan.isSetFluss_append_task() && !scan.isSetFluss_bucket_task();
        }).count();
        Tracers.record(EXTERNAL, prefix + "rawFileRangeNum", String.valueOf(rawFiles));
    }

    public void addSplitScanRangeLocations(SourceSplitBase split, String predicateInfo) {
        TScanRangeLocations scanRangeLocations = new TScanRangeLocations();

        THdfsScanRange hdfsScanRange = new THdfsScanRange();
        hdfsScanRange.setUse_fluss_jni_reader(true);
        hdfsScanRange.setFluss_split_info(encodeSplitToString(split));
        hdfsScanRange.setJni_predicate_info(predicateInfo);
        hdfsScanRange.setFile_length(1);
        hdfsScanRange.setLength(1);
        hdfsScanRange.setFile_format(THdfsFileFormat.UNKNOWN);
        hdfsScanRange.setRelative_path(String.valueOf(split.hashCode()));

        TScanRange scanRange = new TScanRange();
        scanRange.setHdfs_scan_range(hdfsScanRange);
        scanRangeLocations.setScan_range(scanRange);

        TScanRangeLocation scanRangeLocation = new TScanRangeLocation(new TNetworkAddress("-1", -1));
        scanRangeLocations.addToLocations(scanRangeLocation);

        scanRangeLocationsList.add(scanRangeLocations);
    }

    @Override
    protected String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        StringBuilder output = new StringBuilder();

        output.append(prefix).append("TABLE: ").append(flussTable.getName()).append("\n");

        if (null != sortColumn) {
            output.append(prefix).append("SORT COLUMN: ").append(sortColumn).append("\n");
        }
        if (!scanNodePredicates.getPartitionConjuncts().isEmpty()) {
            output.append(prefix).append("PARTITION PREDICATES: ").append(
                    getExplainString(scanNodePredicates.getPartitionConjuncts())).append("\n");
        }
        if (!scanNodePredicates.getNonPartitionConjuncts().isEmpty()) {
            output.append(prefix).append("NON-PARTITION PREDICATES: ").append(
                    getExplainString(scanNodePredicates.getNonPartitionConjuncts())).append("\n");
        }
        if (!scanNodePredicates.getNoEvalPartitionConjuncts().isEmpty()) {
            output.append(prefix).append("NO EVAL-PARTITION PREDICATES: ").append(
                    getExplainString(scanNodePredicates.getNoEvalPartitionConjuncts())).append("\n");
        }
        if (!scanNodePredicates.getMinMaxConjuncts().isEmpty()) {
            output.append(prefix).append("MIN/MAX PREDICATES: ").append(
                    getExplainString(scanNodePredicates.getMinMaxConjuncts())).append("\n");
        }

        if (detailLevel != VERBOSE) {
            output.append(prefix).append(String.format("cardinality=%s", cardinality));
            output.append("\n");
        }

        output.append(prefix).append(String.format("avgRowSize=%s\n", avgRowSize));

        if (detailLevel == TExplainLevel.VERBOSE) {
            HdfsScanNode.appendDataCacheOptionsInExplain(output, prefix, dataCacheOptions);

            for (SlotDescriptor slotDescriptor : desc.getSlots()) {
                Type type = slotDescriptor.getOriginType();
                if (type.isComplexType()) {
                    output.append(prefix)
                            .append(String.format("Pruned type: %d <-> [%s]\n", slotDescriptor.getId().asInt(), type));
                }
            }

            List<String> partitionNames = GlobalStateMgr.getCurrentState().getMetadataMgr().listPartitionNames(
                    flussTable.getCatalogName(), flussTable.getCatalogDBName(), flussTable.getCatalogTableName(),
                    ConnectorMetadataRequestContext.DEFAULT);
            output.append(prefix).append(
                    String.format("partitions=%s/%s", scanNodePredicates.getSelectedPartitionIds().size(),
                            partitionNames.size() == 0 ? 1 : partitionNames.size()));
            output.append("\n");
        }

        return output.toString();
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        msg.node_type = TPlanNodeType.HDFS_SCAN_NODE;
        THdfsScanNode tHdfsScanNode = new THdfsScanNode();
        tHdfsScanNode.setTuple_id(desc.getId().asInt());
        msg.hdfs_scan_node = tHdfsScanNode;

        String sqlPredicates = getExplainString(conjuncts);
        msg.hdfs_scan_node.setSql_predicates(sqlPredicates);
        msg.hdfs_scan_node.setTable_name(flussTable.getCatalogName() + "." +
                flussTable.getCatalogDBName() + "." + flussTable.getName());

        HdfsScanNode.setScanOptimizeOptionToThrift(tHdfsScanNode, this);
        HdfsScanNode.setCloudConfigurationToThrift(tHdfsScanNode, this.cloudConfiguration);
        HdfsScanNode.setNonEvalPartitionConjunctsToThrift(tHdfsScanNode, this, this.getScanNodePredicates());
        HdfsScanNode.setMinMaxConjunctsToThrift(tHdfsScanNode, this, this.getScanNodePredicates());
        HdfsScanNode.setNonPartitionConjunctsToThrift(msg, this, this.getScanNodePredicates());
        HdfsScanNode.setDataCacheOptionsToThrift(tHdfsScanNode, dataCacheOptions);
    }

    @Override
    public boolean canUseRuntimeAdaptiveDop() {
        return true;
    }

    private static final Base64.Encoder BASE64_ENCODER =
            Base64.getUrlEncoder().withoutPadding();

    public static String encodeSplitToString(SourceSplitBase t) {
        try {
            LakeSource lakeSource = new PaimonLakeSource(null, null);
            SourceSplitSerializer serializer = new SourceSplitSerializer(lakeSource);
            byte[] bytes = serializer.serialize(t);
            return new String(BASE64_ENCODER.encode(bytes), UTF_8);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
