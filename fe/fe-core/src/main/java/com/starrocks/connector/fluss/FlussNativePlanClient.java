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

import com.google.common.annotations.VisibleForTesting;
import com.starrocks.proto.PPlanFlussUnionReadResult;
import com.starrocks.qe.ConnectContext;
import com.starrocks.rpc.BackendServiceClient;
import com.starrocks.rpc.PPlanFlussUnionReadRequest;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TFlussNativePlanRequest;
import com.starrocks.thrift.TFlussNativePlanResult;
import com.starrocks.thrift.TFlussNativeSplit;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStatusCode;
import org.apache.thrift.TException;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Freezes a Fluss UnionRead plan on exactly one execution node.
 *
 * <p>The returned split descriptors are opaque and credential-free. The FE may
 * distribute them to any compatible execution node, but it must never ask each
 * worker to plan independently because that could freeze different lake/log
 * boundaries for one query.
 */
public final class FlussNativePlanClient {
    private FlussNativePlanClient() {
    }

    public static TFlussNativePlanResult plan(TFlussNativePlanRequest thriftRequest) throws IOException {
        List<ComputeNode> candidateNodes = getCandidateNodes();
        if (candidateNodes.isEmpty()) {
            throw new IOException("No alive backend or compute node is available for native Fluss planning");
        }

        if (!thriftRequest.isSetTarget_parallelism()) {
            thriftRequest.setTarget_parallelism(candidateNodes.size());
        }

        long timeoutMs = getPlanningTimeoutMs();
        thriftRequest.setTimeout_ms(timeoutMs);
        rotateCandidates(candidateNodes, thriftRequest);

        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        List<String> failures = new ArrayList<>();
        for (ComputeNode node : candidateNodes) {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0) {
                failures.add("planning timeout expired");
                break;
            }

            TNetworkAddress address = new TNetworkAddress(node.getHost(), node.getBrpcPort());
            PPlanFlussUnionReadRequest rpcRequest = new PPlanFlussUnionReadRequest();
            Future<PPlanFlussUnionReadResult> future = null;
            try {
                TFlussNativePlanRequest candidateRequest = thriftRequest.deepCopy();
                long remainingMillis = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
                candidateRequest.setTimeout_ms(remainingMillis);
                rpcRequest.setRequest(candidateRequest);
                future = BackendServiceClient.getInstance().planFlussUnionRead(address, rpcRequest);
                PPlanFlussUnionReadResult rpcResult =
                        future.get(remainingNanos, TimeUnit.NANOSECONDS);
                TStatusCode statusCode = getStatusCode(rpcResult);
                if (statusCode != TStatusCode.OK) {
                    String errorMessage = getErrorMessage(rpcResult);
                    failures.add(node.getId() + ": " + statusCode + ": " + errorMessage);
                    if (isRequestError(statusCode)) {
                        throw new IOException("Failed to plan native Fluss UnionRead: " + errorMessage);
                    }
                    continue;
                }

                TFlussNativePlanResult result = new TFlussNativePlanResult();
                rpcRequest.getResult(result);
                validateResult(result);
                return result;
            } catch (InterruptedException e) {
                cancelFuture(future);
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while planning native Fluss UnionRead", e);
            } catch (TimeoutException e) {
                cancelFuture(future);
                failures.add(node.getId() + ": timed out");
            } catch (ExecutionException e) {
                failures.add(node.getId() + ": " + rootMessage(e));
            } catch (TException | RuntimeException e) {
                failures.add(node.getId() + ": " + rootMessage(e));
            }
        }

        throw new IOException("Failed to plan native Fluss UnionRead on all candidate nodes: " +
                String.join("; ", failures));
    }

    @VisibleForTesting
    static List<ComputeNode> getCandidateNodes() {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        SystemInfoService clusterInfo = globalStateMgr.getNodeMgr().getClusterInfo();
        List<ComputeNode> nodes = new ArrayList<>();
        if (RunMode.isSharedDataMode()) {
            ConnectContext context = ConnectContext.get();
            nodes.addAll(globalStateMgr.getWarehouseMgr().getAliveComputeNodes(
                    context == null ? WarehouseManager.DEFAULT_RESOURCE : context.getCurrentComputeResource()));
        } else {
            Set<Long> nodeIds = new LinkedHashSet<>(clusterInfo.getAvailableBackendIds());
            nodeIds.addAll(clusterInfo.getAvailableComputeNodeIds());
            for (Long nodeId : nodeIds) {
                ComputeNode node = clusterInfo.getBackendOrComputeNode(nodeId);
                if (node != null && node.isAlive()) {
                    nodes.add(node);
                }
            }
        }
        nodes.removeIf(node -> node.getBrpcPort() <= 0);
        nodes.sort(Comparator.comparingLong(ComputeNode::getId));
        return nodes;
    }

    private static long getPlanningTimeoutMs() {
        ConnectContext context = ConnectContext.get();
        long timeoutSeconds = context == null ? 300L : Math.max(1, context.getExecTimeout());
        return TimeUnit.SECONDS.toMillis(timeoutSeconds);
    }

    private static void rotateCandidates(List<ComputeNode> nodes, TFlussNativePlanRequest request) {
        if (nodes.size() <= 1 || !request.isSetQuery_id()) {
            return;
        }
        long hash = request.getQuery_id().getHi() ^ request.getQuery_id().getLo();
        int offset = Math.floorMod(hash, nodes.size());
        if (offset > 0) {
            List<ComputeNode> rotated = new ArrayList<>(nodes.size());
            rotated.addAll(nodes.subList(offset, nodes.size()));
            rotated.addAll(nodes.subList(0, offset));
            nodes.clear();
            nodes.addAll(rotated);
        }
    }

    private static TStatusCode getStatusCode(PPlanFlussUnionReadResult result) {
        if (result == null || result.status == null) {
            return TStatusCode.INTERNAL_ERROR;
        }
        TStatusCode statusCode = TStatusCode.findByValue(result.status.statusCode);
        return statusCode == null ? TStatusCode.UNKNOWN : statusCode;
    }

    private static String getErrorMessage(PPlanFlussUnionReadResult result) {
        if (result == null || result.status == null ||
                result.status.errorMsgs == null || result.status.errorMsgs.isEmpty()) {
            return "backend returned no error message";
        }
        return result.status.errorMsgs.get(0);
    }

    private static boolean isRequestError(TStatusCode statusCode) {
        return statusCode == TStatusCode.INVALID_ARGUMENT ||
                statusCode == TStatusCode.NOT_AUTHORIZED ||
                statusCode == TStatusCode.CONFIGURATION_ERROR;
    }

    private static void validateResult(TFlussNativePlanResult result) throws IOException {
        if (!result.isSetSplits()) {
            throw new IOException("Native Fluss planner returned no split list");
        }
        Set<String> splitIds = new LinkedHashSet<>();
        for (TFlussNativeSplit split : result.getSplits()) {
            if (!split.isSetEncoded_split() || split.getEncoded_split().length == 0) {
                throw new IOException("Native Fluss planner returned an empty opaque split");
            }
            if (!split.isSetDescriptor_version() || split.getDescriptor_version() <= 0) {
                throw new IOException("Native Fluss planner returned an invalid split descriptor version");
            }
            if (!split.isSetSplit_id() || split.getSplit_id().isEmpty()) {
                throw new IOException("Native Fluss planner returned a split without an identifier");
            }
            if (!splitIds.add(split.getSplit_id())) {
                throw new IOException("Native Fluss planner returned duplicate split identifier " +
                        split.getSplit_id());
            }
        }
    }

    private static void cancelFuture(Future<?> future) {
        if (future != null) {
            future.cancel(true);
        }
    }

    private static String rootMessage(Throwable throwable) {
        Throwable current = throwable;
        while (current.getCause() != null) {
            current = current.getCause();
        }
        String message = current.getMessage();
        return message == null || message.isEmpty() ? current.getClass().getSimpleName() : message;
    }
}
