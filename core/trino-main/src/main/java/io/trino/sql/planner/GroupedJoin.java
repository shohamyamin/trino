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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.sql.planner.plan.AggregationNode.Step.INTERMEDIATE;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;

public final class GroupedJoin
{
    private GroupedJoin() {}

    public static List<JoinNode> findBuildLabelJoins(AggregationNode aggregation, Lookup lookup)
    {
        if ((aggregation.getStep() != INTERMEDIATE && !isWideningPartial(aggregation)) ||
                aggregation.isStreamable() || aggregation.getGroupingSetCount() != 1 || aggregation.getAggregations().isEmpty() ||
                aggregation.getGroupingKeys().size() < 2 || aggregation.getGroupingKeys().size() > 16 ||
                aggregation.getGroupingKeys().stream().anyMatch(key -> key.type() != INTEGER && !(key.type() instanceof VarcharType))) {
            return ImmutableList.of();
        }

        Set<Symbol> remaining = new HashSet<>(aggregation.getGroupingKeys());
        ImmutableList.Builder<JoinNode> joins = ImmutableList.builder();
        PlanNode source = lookup.resolve(aggregation.getSource());
        while (source instanceof JoinNode join && !remaining.isEmpty()) {
            if (join.getType() != INNER || !join.getDistributionType().equals(Optional.of(REPLICATED)) ||
                    join.getCriteria().isEmpty() || join.getFilter().isPresent() ||
                    join.getRightOutputSymbols().isEmpty() || !remaining.containsAll(join.getRightOutputSymbols())) {
                return ImmutableList.of();
            }
            remaining.removeAll(join.getRightOutputSymbols());
            joins.add(join);
            source = lookup.resolve(join.getLeft());
        }
        List<JoinNode> result = joins.build();
        List<Symbol> probeSymbols = source.getOutputSymbols();
        if (!remaining.isEmpty() || result.size() < 2 ||
                result.stream().flatMap(join -> join.getCriteria().stream()).anyMatch(clause -> !probeSymbols.contains(clause.getLeft()))) {
            return ImmutableList.of();
        }
        return result;
    }

    private static boolean isWideningPartial(AggregationNode aggregation)
    {
        if (aggregation.getStep() != PARTIAL || !aggregation.isInputReducingAggregation() || aggregation.getAggregations().size() != 1) {
            return false;
        }
        var entry = aggregation.getAggregations().entrySet().iterator().next();
        var arguments = entry.getValue().getArguments();
        return entry.getKey().type() == VARBINARY && arguments.size() == 1 &&
                arguments.getFirst() instanceof Reference input && input.type() instanceof DecimalType decimal && decimal.isShort();
    }
}
