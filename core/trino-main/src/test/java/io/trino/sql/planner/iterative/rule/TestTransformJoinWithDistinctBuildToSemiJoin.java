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
import io.trino.spi.type.Type;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.iterative.rule.test.RuleBuilder;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.SemiJoinNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.semiJoin;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.plan.AggregationNode.groupingSets;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static java.lang.Double.NaN;

public class TestTransformJoinWithDistinctBuildToSemiJoin
        extends BaseRuleTest
{
    @Test
    public void testHighCardinalityBuild()
    {
        assertRule(BIGINT, 100, 80)
                .on(this::join)
                .matches(project(filter(
                        new Reference(BOOLEAN, "match"),
                        semiJoin("a",
                                "b",
                                "match",
                                Optional.of(SemiJoinNode.DistributionType.REPLICATED),
                                values("a"),
                                values("b")))));
    }

    @Test
    public void testBuildStatistics()
    {
        assertRule(BIGINT, 100, 10).on(this::join).doesNotFire();
        assertRule(BIGINT, 100, NaN).on(this::join).doesNotFire();
        assertRule(BIGINT, NaN, 80).on(this::join).doesNotFire();
        assertRule(BIGINT, 20_000_000, 11_000_000).on(this::join).doesNotFire();
    }

    @Test
    public void testPartitioned()
    {
        assertRule(BIGINT, 100, 80)
                .on(p -> join(p).withDistributionType(PARTITIONED))
                .doesNotFire();
    }

    @Test
    public void testBuildOutput()
    {
        assertRule(BIGINT, 100, 80)
                .on(p -> {
                    Symbol b = p.symbol("b", BIGINT);
                    return join(p, distinct(p, b), b, List.of(b), Optional.empty());
                })
                .doesNotFire();
    }

    @Test
    public void testResidualFilter()
    {
        assertRule(BIGINT, 100, 80)
                .on(p -> {
                    Symbol b = p.symbol("b", BIGINT);
                    return join(p, distinct(p, b), b, List.of(), Optional.of(comparison(GREATER_THAN, b.toSymbolReference(), new Constant(BIGINT, 1L))));
                })
                .doesNotFire();
    }

    @Test
    public void testAdditionalGroupingKey()
    {
        assertRule(BIGINT, 100, 80)
                .on(p -> {
                    Symbol b = p.symbol("b", BIGINT);
                    Symbol c = p.symbol("c", BIGINT);
                    AggregationNode aggregation = p.aggregation(builder -> builder
                            .singleGroupingSet(b, c)
                            .source(p.values(new PlanNodeId("build"), b, c)));
                    return join(p, aggregation, b, List.of(), Optional.empty());
                })
                .doesNotFire();
    }

    @Test
    public void testMultipleGroupingSets()
    {
        assertRule(BIGINT, 100, 80)
                .on(p -> {
                    Symbol b = p.symbol("b", BIGINT);
                    AggregationNode aggregation = p.aggregation(builder -> builder
                            .groupingSets(groupingSets(List.of(b), 2, Set.of(1)))
                            .source(p.values(new PlanNodeId("build"), b)));
                    return join(p, aggregation, b, List.of(), Optional.empty());
                })
                .doesNotFire();
    }

    @Test
    public void testKeySupportingNaN()
    {
        assertRule(DOUBLE, 100, 80)
                .on(p -> {
                    Symbol b = p.symbol("b", DOUBLE);
                    return join(p, distinct(p, b), b, List.of(), Optional.empty());
                })
                .doesNotFire();
    }

    private RuleBuilder assertRule(Type type, double rows, double distinctValues)
    {
        return tester().assertThat(new TransformJoinWithDistinctBuildToSemiJoin(tester().getPlannerContext().getTypeOperators()))
                .overrideStats("build", PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(rows)
                        .addSymbolStatistics(new Symbol(type, "b"), SymbolStatsEstimate.builder().setDistinctValuesCount(distinctValues).build())
                        .build());
    }

    private JoinNode join(PlanBuilder p)
    {
        Symbol b = p.symbol("b", BIGINT);
        return join(p, distinct(p, b), b, List.of(), Optional.empty());
    }

    private static AggregationNode distinct(PlanBuilder p, Symbol b)
    {
        return p.aggregation(builder -> builder
                .singleGroupingSet(b)
                .source(p.values(new PlanNodeId("build"), b)));
    }

    private static JoinNode join(PlanBuilder p, AggregationNode build, Symbol b, List<Symbol> buildOutputs, Optional<Expression> filter)
    {
        Symbol a = p.symbol("a", b.type());
        return p.join(INNER, p.values(a), build, List.of(new EquiJoinClause(a, b)), List.of(a), buildOutputs, filter)
                .withDistributionType(REPLICATED);
    }
}
