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
package io.trino.sql.planner.iterative.rule;

import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.SymbolStatsEstimate;
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SemiJoinNode;

import java.util.List;
import java.util.Optional;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getJoinMaxBroadcastTableSize;
import static io.trino.matching.Capture.newCapture;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.Patterns.Join.right;
import static io.trino.sql.planner.plan.Patterns.aggregation;
import static io.trino.sql.planner.plan.Patterns.join;
import static java.lang.Double.isNaN;
import static java.util.Objects.requireNonNull;

/**
 * When a broadcast join only tests membership, let the semi-join's set builder
 * eliminate duplicates instead of repartitioning and aggregating the build first.
 */
public class TransformJoinWithDistinctBuildToSemiJoin
        implements Rule<JoinNode>
{
    private static final Capture<AggregationNode> DISTINCT = newCapture();
    private static final Pattern<JoinNode> PATTERN = join()
            .matching(node -> node.getType() == INNER &&
                    node.getDistributionType().equals(Optional.of(REPLICATED)) &&
                    node.getCriteria().size() == 1 &&
                    node.getFilter().isEmpty() &&
                    node.getRightOutputSymbols().isEmpty() &&
                    node.getDynamicFilters().size() <= 1)
            .with(right().matching(aggregation()
                    .matching(node -> node.getStep() == SINGLE &&
                            node.producesDistinctRows() &&
                            node.getGroupIdSymbol().isEmpty() &&
                            !node.hasEmptyGroupingSet())
                    .capturedAs(DISTINCT)));

    private final TypeOperators typeOperators;

    public TransformJoinWithDistinctBuildToSemiJoin(TypeOperators typeOperators)
    {
        this.typeOperators = requireNonNull(typeOperators, "typeOperators is null");
    }

    @Override
    public Pattern<JoinNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Result apply(JoinNode join, Captures captures, Context context)
    {
        AggregationNode distinct = captures.get(DISTINCT);
        EquiJoinClause clause = getOnlyElement(join.getCriteria());
        Symbol key = clause.getRight();
        if (!distinct.getGroupingKeys().equals(List.of(key))) {
            return Result.empty();
        }

        // The set uses IDENTICAL. Only use it when that falls back to equality for non-null keys
        // (in particular, not for NaN or structured values containing nulls).
        if (!key.type().getTypeOperatorDeclaration(typeOperators).getIdenticalOperators().isEmpty()) {
            return Result.empty();
        }

        PlanNodeStatsEstimate stats = context.getStatsProvider().getStats(distinct.getSource());
        SymbolStatsEstimate keyStats = stats.getSymbolStatistics(key);
        // Keep the distinct if it could more than halve the broadcast, or if the raw build may be too large.
        if (stats.isOutputRowCountUnknown() ||
                isNaN(keyStats.getDistinctValuesCount()) ||
                keyStats.getDistinctValuesCount() * 2 < stats.getOutputRowCount() ||
                (!(key.type() instanceof FixedWidthType) && isNaN(keyStats.getAverageRowSize())) ||
                stats.getOutputSizeInBytes(distinct.getSource().getOutputSymbols()) > getJoinMaxBroadcastTableSize(context.getSession()).toBytes()) {
            return Result.empty();
        }

        Symbol match = context.getSymbolAllocator().newSymbol("match", BOOLEAN);
        SemiJoinNode semiJoin = new SemiJoinNode(
                join.getId(),
                join.getLeft(),
                distinct.getSource(),
                clause.getLeft(),
                key,
                match,
                Optional.of(SemiJoinNode.DistributionType.REPLICATED),
                join.getDynamicFilters().keySet().stream().findFirst());
        FilterNode filter = new FilterNode(context.getIdAllocator().getNextId(), semiJoin, match.toSymbolReference());
        return Result.ofPlanNode(new ProjectNode(context.getIdAllocator().getNextId(), filter, Assignments.identity(join.getOutputSymbols())));
    }
}
