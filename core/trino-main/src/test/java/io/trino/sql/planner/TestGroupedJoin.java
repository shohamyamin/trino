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
import io.trino.metadata.TestingFunctionResolution;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.plan.AggregationNode.Step.INTERMEDIATE;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static org.assertj.core.api.Assertions.assertThat;

final class TestGroupedJoin
{
    @Test
    void testOnlyIntermediateOverReplicatedBuildLabels()
    {
        PlanBuilder p = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        Symbol firstKey = p.symbol("first_key", INTEGER);
        Symbol secondKey = p.symbol("second_key", INTEGER);
        Symbol state = p.symbol("state", VARBINARY);
        Symbol firstId = p.symbol("first_id", INTEGER);
        Symbol secondId = p.symbol("second_id", INTEGER);
        Symbol label = p.symbol("label", VARCHAR);
        Symbol year = p.symbol("year", INTEGER);
        JoinNode first = p.join(
                        INNER,
                        p.values(firstKey, secondKey, state),
                        p.values(firstId, label),
                        ImmutableList.of(new EquiJoinClause(firstKey, firstId)),
                        ImmutableList.of(secondKey, state),
                        ImmutableList.of(label),
                        Optional.empty())
                .withDistributionType(REPLICATED);
        JoinNode second = p.join(
                        INNER,
                        first,
                        p.values(secondId, year),
                        ImmutableList.of(new EquiJoinClause(secondKey, secondId)),
                        ImmutableList.of(label, state),
                        ImmutableList.of(year),
                        Optional.empty())
                .withDistributionType(REPLICATED);
        AggregationNode.Aggregation sum = new AggregationNode.Aggregation(
                new TestingFunctionResolution().resolveFunction("sum", fromTypes(createDecimalType(10, 2))),
                ImmutableList.of(state.toSymbolReference()),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
        AggregationNode intermediate = p.aggregation(builder -> builder.source(second)
                .addAggregation(state, sum)
                .singleGroupingSet(label, year)
                .step(INTERMEDIATE));
        assertThat(GroupedJoin.findBuildLabelJoins(intermediate)).containsExactly(second, first);
        assertThat(GroupedJoin.findBuildLabelJoins(AggregationNode.builderFrom(intermediate).setStep(PARTIAL).build())).isEmpty();
        AggregationNode partitioned = (AggregationNode) intermediate.replaceChildren(ImmutableList.of(second.withDistributionType(PARTITIONED)));
        assertThat(GroupedJoin.findBuildLabelJoins(partitioned)).isEmpty();
    }
}
