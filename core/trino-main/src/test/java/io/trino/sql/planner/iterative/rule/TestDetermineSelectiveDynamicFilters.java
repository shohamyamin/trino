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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.SymbolStatsEstimate;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.assertions.PlanMatchPattern;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.iterative.rule.test.RuleBuilder;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SystemSessionProperties.DYNAMIC_FILTERING_SELECTIVE_JOIN_BUILD_RATIO_THRESHOLD;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.plan.JoinType.INNER;

public class TestDetermineSelectiveDynamicFilters
        extends BaseRuleTest
{
    @Test
    public void testSmallBuildSideIsSelective()
    {
        rule(1_000_000, 1_000_000, 100_000, 100_000)
                .on(TestDetermineSelectiveDynamicFilters::joinWithDynamicFilter)
                .matches(selectiveJoin(true));
    }

    @Test
    public void testBuildSideCoveringProbeKeysIsNotSelective()
    {
        rule(1_000_000, 500_000, 500_000, 500_000)
                .on(TestDetermineSelectiveDynamicFilters::joinWithDynamicFilter)
                .doesNotFire();
    }

    @Test
    public void testBuildKeysAreLimitedByBuildRows()
    {
        // the build side has few rows even though its key statistics are not reduced
        rule(1_000_000, 1_000_000, 100_000, 10_000_000)
                .on(TestDetermineSelectiveDynamicFilters::joinWithDynamicFilter)
                .matches(selectiveJoin(true));
    }

    @Test
    public void testBuildKeysEqualToThresholdAreSelective()
    {
        rule(1_000_000, 1_000_000, 950_000, 950_000)
                .on(TestDetermineSelectiveDynamicFilters::joinWithDynamicFilter)
                .matches(selectiveJoin(true));
        rule(1_000_000, 1_000_000, 950_001, 950_001)
                .on(TestDetermineSelectiveDynamicFilters::joinWithDynamicFilter)
                .doesNotFire();
    }

    @Test
    public void testUnknownProbeKeys()
    {
        rule(1_000_000, Double.NaN, 100_000, 100_000)
                .on(TestDetermineSelectiveDynamicFilters::joinWithDynamicFilter)
                .doesNotFire();
    }

    @Test
    public void testUnknownStatistics()
    {
        tester().assertThat(new DetermineSelectiveDynamicFilters())
                .on(TestDetermineSelectiveDynamicFilters::joinWithDynamicFilter)
                .doesNotFire();
    }

    @Test
    public void testThresholdSessionProperty()
    {
        rule(1_000_000, 1_000_000, 100_000, 100_000)
                .setSystemProperty(DYNAMIC_FILTERING_SELECTIVE_JOIN_BUILD_RATIO_THRESHOLD, "0.05")
                .on(TestDetermineSelectiveDynamicFilters::joinWithDynamicFilter)
                .doesNotFire();
        rule(1_000_000, 1_000_000, 100_000, 100_000)
                .setSystemProperty(DYNAMIC_FILTERING_SELECTIVE_JOIN_BUILD_RATIO_THRESHOLD, "0")
                .on(TestDetermineSelectiveDynamicFilters::joinWithDynamicFilter)
                .doesNotFire();
    }

    @Test
    public void testDynamicFilteringDisabled()
    {
        rule(1_000_000, 1_000_000, 100_000, 100_000)
                .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "false")
                .on(TestDetermineSelectiveDynamicFilters::joinWithDynamicFilter)
                .doesNotFire();
    }

    @Test
    public void testJoinWithoutDynamicFilters()
    {
        tester().assertThat(new DetermineSelectiveDynamicFilters())
                .overrideStats("probe", stats(1_000_000, 1_000_000, "probe_key"))
                .overrideStats("build", stats(100_000, 100_000, "build_key"))
                .on(p -> {
                    Symbol probeKey = p.symbol("probe_key", BIGINT);
                    Symbol buildKey = p.symbol("build_key", BIGINT);
                    return p.join(
                            INNER,
                            p.values(new PlanNodeId("probe"), probeKey),
                            p.values(new PlanNodeId("build"), buildKey),
                            new JoinNode.EquiJoinClause(probeKey, buildKey));
                })
                .doesNotFire();
    }

    private RuleBuilder rule(double probeRows, double probeKeys, double buildRows, double buildKeys)
    {
        return tester().assertThat(new DetermineSelectiveDynamicFilters())
                .overrideStats("probe", stats(probeRows, probeKeys, "probe_key"))
                .overrideStats("build", stats(buildRows, buildKeys, "build_key"));
    }

    private static JoinNode joinWithDynamicFilter(PlanBuilder p)
    {
        Symbol probeKey = p.symbol("probe_key", BIGINT);
        Symbol buildKey = p.symbol("build_key", BIGINT);
        return p.join(
                INNER,
                p.values(new PlanNodeId("probe"), probeKey),
                p.values(new PlanNodeId("build"), buildKey),
                ImmutableList.of(new JoinNode.EquiJoinClause(probeKey, buildKey)),
                ImmutableList.of(probeKey),
                ImmutableList.of(buildKey),
                Optional.empty(),
                ImmutableMap.of(new DynamicFilterId("DF"), buildKey));
    }

    private static PlanNodeStatsEstimate stats(double rows, double keys, String symbol)
    {
        return PlanNodeStatsEstimate.builder()
                .setOutputRowCount(rows)
                .addSymbolStatistics(new Symbol(BIGINT, symbol), SymbolStatsEstimate.builder()
                        .setDistinctValuesCount(keys)
                        .build())
                .build();
    }

    private static PlanMatchPattern selectiveJoin(boolean selective)
    {
        return join(INNER, builder -> builder
                .equiCriteria("probe_key", "build_key")
                .selectiveDynamicFilters(selective)
                .left(values("probe_key"))
                .right(values("build_key")));
    }
}
