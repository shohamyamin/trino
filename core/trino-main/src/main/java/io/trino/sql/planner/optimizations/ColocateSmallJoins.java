/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.sql.planner.optimizations;

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.cost.CachingStatsProvider;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsCalculator;
import io.trino.cost.StatsProvider;
import io.trino.cost.TaskCountEstimator;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TableProperties.TablePartitioning;
import io.trino.operator.RetryPolicy;
import io.trino.spi.type.FixedWidthType;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.iterative.rule.DetermineTableScanNodePartitioning;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getJoinMaxBroadcastTableSize;
import static io.trino.SystemSessionProperties.getMinInputRowsPerTask;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.isColocatedJoinEnabled;
import static io.trino.SystemSessionProperties.isUseExactPartitioning;
import static io.trino.SystemSessionProperties.isUseTableScanNodePartitioning;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.SimplePlanRewriter.rewriteWith;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * Run a small join tree in a single connector partition. Only rewrite whole inputs to
 * a remote exchange, so the distribution seen by the rest of the plan is unchanged.
 */
public class ColocateSmallJoins
        implements PlanOptimizer
{
    private static final int MAX_PLAN_NODES = 64;

    private final Metadata metadata;
    private final StatsCalculator statsCalculator;
    private final TaskCountEstimator taskCountEstimator;
    private final NodePartitioningManager nodePartitioningManager;

    public ColocateSmallJoins(Metadata metadata, StatsCalculator statsCalculator, TaskCountEstimator taskCountEstimator, NodePartitioningManager nodePartitioningManager)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.statsCalculator = requireNonNull(statsCalculator, "statsCalculator is null");
        this.taskCountEstimator = requireNonNull(taskCountEstimator, "taskCountEstimator is null");
        this.nodePartitioningManager = requireNonNull(nodePartitioningManager, "nodePartitioningManager is null");
    }

    @Override
    public PlanNode optimize(PlanNode plan, Context context)
    {
        Session session = context.session();
        if (!isColocatedJoinEnabled(session) ||
                !isUseTableScanNodePartitioning(session) ||
                isUseExactPartitioning(session) ||
                getRetryPolicy(session) != RetryPolicy.NONE) {
            return plan;
        }

        StatsProvider stats = new CachingStatsProvider(statsCalculator, session, context.tableStatsProvider());
        return rewriteWith(new SimplePlanRewriter<Void>()
        {
            @Override
            public PlanNode visitExchange(ExchangeNode node, RewriteContext<Void> context)
            {
                if (node.getScope() != REMOTE || node.getOrderingScheme().isPresent() || node.getPartitioningScheme().isReplicateNullsAndAny()) {
                    return context.defaultRewrite(node);
                }
                return replaceChildren(node, node.getSources().stream()
                        .map(source -> tryColocate(session, stats, source).orElseGet(() -> context.rewrite(source)))
                        .collect(toImmutableList()));
            }
        }, plan);
    }

    private Optional<PlanNode> tryColocate(Session session, StatsProvider stats, PlanNode source)
    {
        List<PlanNode> nodes = new ArrayList<>();
        if (!collect(source, nodes) ||
                nodes.stream().noneMatch(JoinNode.class::isInstance) ||
                nodes.stream().noneMatch(ExchangeNode.class::isInstance) ||
                !isSmall(session, stats, nodes)) {
            return Optional.empty();
        }

        Map<TableScanNode, TableScanNode> scans = new IdentityHashMap<>();
        Optional<PartitioningHandle> required = Optional.empty();
        for (PlanNode node : nodes) {
            if (!(node instanceof TableScanNode scan)) {
                continue;
            }
            Optional<TableHandle> table = metadata.applyPartitioning(session, scan.getTable(), required, ImmutableList.of());
            if (table.isEmpty()) {
                return Optional.empty();
            }
            Optional<TablePartitioning> partitioning = metadata.getTableProperties(session, table.get()).getTablePartitioning();
            if (partitioning.isEmpty() ||
                    !partitioning.get().partitioningColumns().isEmpty() ||
                    (required.isPresent() && !required.get().equals(partitioning.get().partitioningHandle()))) {
                return Optional.empty();
            }
            // The handle includes both the catalog and the transaction.
            if (required.isEmpty()) {
                PartitioningHandle handle = partitioning.get().partitioningHandle();
                if (nodePartitioningManager.getConnectorBucketNodeMap(session, handle).filter(map -> map.getBucketCount() == 1).isEmpty()) {
                    return Optional.empty();
                }
                required = Optional.of(handle);
            }
            TableScanNode partitioned = DetermineTableScanNodePartitioning.setUseConnectorNodePartitioning(
                    metadata, nodePartitioningManager, taskCountEstimator, session, scan.withTableHandle(table.get()));
            if (!partitioned.isUseConnectorNodePartitioning()) {
                return Optional.empty();
            }
            scans.put(scan, partitioned);
        }
        return Optional.of(rewrite(source, scans));
    }

    private static boolean collect(PlanNode node, List<PlanNode> nodes)
    {
        if (nodes.size() >= MAX_PLAN_NODES) {
            return false;
        }
        nodes.add(node);
        boolean supported = switch (node) {
            case JoinNode join -> join.getType() == INNER && !join.getCriteria().isEmpty();
            case TableScanNode scan -> !scan.isUpdateTarget() && scan.getUseConnectorNodePartitioning().equals(Optional.of(false));
            case ExchangeNode exchange -> exchange.getScope() == REMOTE &&
                    exchange.getOrderingScheme().isEmpty() &&
                    !exchange.getPartitioningScheme().isReplicateNullsAndAny() &&
                    exchange.getSources().size() == 1 &&
                    exchange.getInputs().getFirst().equals(exchange.getOutputSymbols()) &&
                    exchange.getSources().getFirst().getOutputSymbols().equals(exchange.getOutputSymbols());
            case ProjectNode _, FilterNode _ -> true;
            default -> false;
        };
        if (!supported) {
            return false;
        }
        for (PlanNode child : node.getSources()) {
            if (!collect(child, nodes)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isSmall(Session session, StatsProvider stats, List<PlanNode> nodes)
    {
        // Budget one page across all scans and intermediate results, not one page per input.
        double remainingBytes = min(DEFAULT_MAX_PAGE_SIZE_IN_BYTES, getJoinMaxBroadcastTableSize(session).toBytes());
        double remainingRows = getMinInputRowsPerTask(session);
        for (PlanNode node : nodes) {
            if (node instanceof ExchangeNode) {
                continue;
            }
            PlanNodeStatsEstimate estimate = stats.getStats(node);
            // getOutputSizeInBytes substitutes a default size for unknown variable-width columns.
            if (node.getOutputSymbols().stream()
                    .anyMatch(symbol -> !(symbol.type() instanceof FixedWidthType) && !Double.isFinite(estimate.getSymbolStatistics(symbol).getAverageRowSize()))) {
                return false;
            }
            remainingBytes -= estimate.getOutputSizeInBytes(node.getOutputSymbols());
            remainingRows -= estimate.getOutputRowCount();
            if (!(remainingBytes >= 0 && remainingRows >= 0)) {
                return false;
            }
        }
        return true;
    }

    private static PlanNode rewrite(PlanNode node, Map<TableScanNode, TableScanNode> scans)
    {
        if (node instanceof TableScanNode scan) {
            return scans.get(scan);
        }
        if (node instanceof ExchangeNode exchange) {
            return rewrite(exchange.getSources().getFirst(), scans);
        }
        if (node instanceof JoinNode join) {
            // The fixed stage schedules build splits before probe splits, including for dynamic filters.
            node = join.withDistributionType(PARTITIONED);
        }
        return node.replaceChildren(node.getSources().stream().map(child -> rewrite(child, scans)).collect(toImmutableList()));
    }
}
