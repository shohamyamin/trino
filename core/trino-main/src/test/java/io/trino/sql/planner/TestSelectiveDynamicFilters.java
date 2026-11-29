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

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.sql.planner.assertions.BasePlanTest;
import org.junit.jupiter.api.Test;

import static io.trino.SystemSessionProperties.DYNAMIC_FILTERING_SELECTIVE_JOIN_BUILD_RATIO_THRESHOLD;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.BROADCAST;
import static io.trino.sql.planner.OptimizerConfig.JoinReorderingStrategy.NONE;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.plan.JoinType.INNER;

public class TestSelectiveDynamicFilters
        extends BasePlanTest
{
    public TestSelectiveDynamicFilters()
    {
        super(ImmutableMap.of(
                ENABLE_DYNAMIC_FILTERING, "true",
                JOIN_REORDERING_STRATEGY, NONE.name(),
                JOIN_DISTRIBUTION_TYPE, BROADCAST.name()));
    }

    @Test
    public void testFilteredBuildSideIsSelective()
    {
        // one in five orders qualifies
        assertPlan(
                "SELECT l.extendedprice FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey WHERE o.orderpriority = '1-URGENT'",
                anyTree(
                        join(INNER, builder -> builder
                                .ignoreEquiCriteria()
                                .selectiveDynamicFilters(true)
                                .left(anyTree(tableScan("lineitem")))
                                .right(anyTree(tableScan("orders"))))));
    }

    @Test
    public void testUnfilteredBuildSideIsNotSelective()
    {
        assertPlan(
                "SELECT l.extendedprice FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey",
                anyTree(
                        join(INNER, builder -> builder
                                .ignoreEquiCriteria()
                                .selectiveDynamicFilters(false)
                                .left(anyTree(tableScan("lineitem")))
                                .right(anyTree(tableScan("orders"))))));
    }

    @Test
    public void testThresholdZeroDisablesTheDecision()
    {
        assertPlan(
                "SELECT l.extendedprice FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey WHERE o.orderpriority = '1-URGENT'",
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(DYNAMIC_FILTERING_SELECTIVE_JOIN_BUILD_RATIO_THRESHOLD, "0")
                        .build(),
                anyTree(
                        join(INNER, builder -> builder
                                .ignoreEquiCriteria()
                                .selectiveDynamicFilters(false)
                                .left(anyTree(tableScan("lineitem")))
                                .right(anyTree(tableScan("orders"))))));
    }
}
