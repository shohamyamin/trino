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
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.testing.MaterializedRow;
import io.trino.testing.StandaloneQueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.SystemSessionProperties.ENABLE_STATS_CALCULATOR;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_MAX_BROADCAST_TABLE_SIZE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.MAX_RECURSION_DEPTH;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.Arrays.asList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestTaggedJoinLayers
        extends BasePlanTest
{
    @Language("SQL")
    private static final String TREE =
            """
            WITH RECURSIVE tree(root, id, depth) AS (
                SELECT nationkey, nationkey, 0 FROM nation WHERE regionkey = 1
                UNION ALL
                SELECT tree.root, n.nationkey, tree.depth + 1
                FROM tree JOIN nation n ON n.regionkey = tree.id)
            SELECT root, id FROM tree
            """;

    @Test
    public void testReorderedChain()
    {
        Session session = Session.builder(getPlanTester().getDefaultSession()).setSystemProperty(MAX_RECURSION_DEPTH, "10").build();
        PlanNode plan = plan(session, TREE + " JOIN region ON regionkey = tree.id");
        // Twelve independent branches of length 1..12, including convergence, plus the consumer.
        assertThat(searchFrom(plan).whereIsInstanceOfAny(TableScanNode.class).findAll())
                .hasSize(79)
                .extracting(PlanNode::getId)
                .doesNotHaveDuplicates();
        assertThat(searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).count()).isLessThan(67);
        assertThat(taggedJoins(plan)).isNotEmpty()
                .allSatisfy(join -> assertThat(join.getDistributionType()).contains(REPLICATED));
        PlanNode convergence = searchFrom(plan).whereIsInstanceOfAny(WindowNode.class).findOnlyElement();
        assertThat(searchFrom(convergence).whereIsInstanceOfAny(JoinNode.class).count()).isEqualTo(11);
        assertThat(taggedJoins(convergence)).isEmpty();
    }

    @Test
    public void testBroadcastBudget()
    {
        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(MAX_RECURSION_DEPTH, "3")
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .build();
        // Each tagged build needs 25 * (9 + 9 + 5) bytes. Only the first pair fits in 1200 bytes.
        assertThat(taggedJoins(plan(Session.builder(session).setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "1200B").build(), TREE))).hasSize(1);
        assertThat(taggedJoins(plan(Session.builder(session).setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "1kB").build(), TREE))).isEmpty();
        assertThat(taggedJoins(plan(Session.builder(session).setSystemProperty(ENABLE_STATS_CALCULATOR, "false").build(), TREE))).isEmpty();
        assertThat(taggedJoins(plan(Session.builder(session).setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED").build(), TREE))).isEmpty();
    }

    private PlanNode plan(Session session, @Language("SQL") String query)
    {
        var tester = getPlanTester();
        return tester.inTransaction(session, transaction -> {
            Plan plan = tester.createPlan(transaction, query, tester.getPlanOptimizers(false), OPTIMIZED_AND_VALIDATED, NOOP, createPlanOptimizersStatsCollector());
            tester.createSubPlans(transaction, plan, false);
            return plan.getRoot();
        });
    }

    private static List<JoinNode> taggedJoins(PlanNode plan)
    {
        return searchFrom(plan).where(node -> node instanceof JoinNode join && join.getCriteria().size() == 2).findAll().stream()
                .map(JoinNode.class::cast)
                .toList();
    }

    @Test
    public void testDuplicateAndNullKeys()
    {
        Session session = testSessionBuilder()
                .setCatalog("mock")
                .setSchema("default")
                .setSystemProperty(MAX_RECURSION_DEPTH, "3")
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .build();
        try (var runner = new StandaloneQueryRunner(session)) {
            runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("id", BIGINT), new ColumnMetadata("parent", BIGINT)))
                    .withGetTableStatistics(_ -> TableStatistics.builder().setRowCount(Estimate.of(7)).build())
                    .withData(_ -> ImmutableList.of(
                            ImmutableList.of(0L, 0L),
                            ImmutableList.of(1L, 0L),
                            ImmutableList.of(2L, 1L),
                            ImmutableList.of(2L, 1L),
                            ImmutableList.of(3L, 2L),
                            ImmutableList.of(5L, 3L),
                            ImmutableList.of(4L, 3L)))
                    .build()));
            runner.createCatalog("mock", "mock", ImmutableMap.of());
            @Language("SQL") String query =
                    """
                    WITH RECURSIVE tree(root, id, depth) AS (
                        SELECT nullif(id, 0) + 10, nullif(id, 0), 0 FROM edges WHERE parent = 0
                        UNION ALL
                        SELECT tree.root, e.id, tree.depth + 1 FROM tree JOIN edges e ON nullif(e.parent, 0) = tree.id)
                    SELECT root, id FROM tree
                    """;
            var result = runner.executeWithPlan(session, query);
            assertThat(taggedJoins(result.queryPlan().orElseThrow().getRoot())).hasSize(2);
            assertThat(result.result().getMaterializedRows()).extracting(MaterializedRow::getFields)
                    .containsExactlyInAnyOrder(
                            asList(null, null),
                            asList(11L, 1L),
                            asList(11L, 2L),
                            asList(11L, 2L),
                            asList(11L, 3L),
                            asList(11L, 3L),
                            asList(11L, 5L),
                            asList(11L, 5L),
                            asList(11L, 4L),
                            asList(11L, 4L));
            Session lowerLimit = Session.builder(session).setSystemProperty(MAX_RECURSION_DEPTH, "2").build();
            assertThatThrownBy(() -> runner.execute(lowerLimit, query)).hasMessageContaining("Recursion depth limit exceeded (2)");
        }
    }
}
