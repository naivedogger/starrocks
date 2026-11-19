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

import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.thrift.THdfsFileFormat;
import com.starrocks.thrift.THdfsScanRange;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TPaimonDeletionFile;
import com.starrocks.thrift.TScanRange;
import com.starrocks.thrift.TScanRangeLocation;
import com.starrocks.thrift.TScanRangeLocations;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.RawFile;

import java.util.List;
import javax.annotation.Nullable;

final class PaimonRawScanRanges {
    private PaimonRawScanRanges() { }

    private static THdfsFileFormat fromType(String type) {
        THdfsFileFormat tHdfsFileFormat;
        switch (type) {
            case "orc":
                tHdfsFileFormat = THdfsFileFormat.ORC;
                break;
            case "parquet":
                tHdfsFileFormat = THdfsFileFormat.PARQUET;
                break;
            default:
                tHdfsFileFormat = THdfsFileFormat.UNKNOWN;
        }
        return tHdfsFileFormat;
    }

    static void addFile(List<TScanRangeLocations> scanRangeLocationsList, RawFile rawFile,
                        @Nullable DeletionFile deletionFile) {
        long splitSize = ConnectContext.get().getSessionVariable().getConnectorMaxSplitSize();
        // Guard against invalid values: 0 or negative
        if (splitSize <= 0) {
            splitSize = SessionVariable.DEFAULT_SESSION_VARIABLE.getConnectorMaxSplitSize();
        }
        long totalSize = rawFile.length();
        long offset = rawFile.offset();
        boolean needSplit = totalSize > splitSize;
        if (needSplit) {
            addRanges(scanRangeLocationsList, rawFile, offset, totalSize, splitSize, deletionFile);
        } else {
            addRawFileScanRangeLocations(scanRangeLocationsList, rawFile, deletionFile);
        }
    }

    static void addRanges(List<TScanRangeLocations> scanRangeLocationsList, RawFile rawFile,
                          long offset, long length, long splitSize, @Nullable DeletionFile deletionFile) {
        long remainingBytes = length;
        do {
            if (remainingBytes < 2 * splitSize) {
                addRawFileScanRangeLocations(scanRangeLocationsList, rawFile,
                        offset + length - remainingBytes, remainingBytes, deletionFile);
                remainingBytes = 0;
            } else {
                addRawFileScanRangeLocations(scanRangeLocationsList, rawFile,
                        offset + length - remainingBytes, splitSize, deletionFile);
                remainingBytes -= splitSize;
            }
        } while (remainingBytes > 0);
    }

    private static void addRawFileScanRangeLocations(List<TScanRangeLocations> scanRangeLocationsList, RawFile rawFile,
                                                   @Nullable DeletionFile deletionFile) {
        addRawFileScanRangeLocations(scanRangeLocationsList, rawFile, rawFile.offset(), rawFile.length(), deletionFile);
    }

    private static void addRawFileScanRangeLocations(List<TScanRangeLocations> scanRangeLocationsList, RawFile rawFile,
                                                   long offset, long length, @Nullable DeletionFile deletionFile) {
        TScanRangeLocations scanRangeLocations = new TScanRangeLocations();

        THdfsScanRange hdfsScanRange = new THdfsScanRange();
        hdfsScanRange.setUse_paimon_jni_reader(false);
        hdfsScanRange.setFull_path(rawFile.path());
        hdfsScanRange.setOffset(offset);
        hdfsScanRange.setFile_length(rawFile.length());
        hdfsScanRange.setLength(length);
        hdfsScanRange.setFile_format(fromType(rawFile.format()));

        if (null != deletionFile) {
            TPaimonDeletionFile paimonDeletionFile = new TPaimonDeletionFile();
            paimonDeletionFile.setPath(deletionFile.path());
            paimonDeletionFile.setOffset(deletionFile.offset());
            paimonDeletionFile.setLength(deletionFile.length());
            hdfsScanRange.setPaimon_deletion_file(paimonDeletionFile);
        }

        TScanRange scanRange = new TScanRange();
        scanRange.setHdfs_scan_range(hdfsScanRange);
        scanRangeLocations.setScan_range(scanRange);

        TScanRangeLocation scanRangeLocation = new TScanRangeLocation(new TNetworkAddress("-1", -1));
        scanRangeLocations.addToLocations(scanRangeLocation);

        scanRangeLocationsList.add(scanRangeLocations);
    }
}
