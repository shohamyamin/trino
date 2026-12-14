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
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.testing.MaterializedRow;
import io.trino.testing.StandaloneQueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Optional;

import static io.trino.SystemSessionProperties.COST_ESTIMATION_WORKER_COUNT;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.ENABLE_STATS_CALCULATOR;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_MAX_BROADCAST_TABLE_SIZE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.MAX_RECURSION_DEPTH;
import static io.trino.SystemSessionProperties.QUERY_MAX_STAGE_COUNT;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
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
    @Timeout(60)
    public void testMixedChain()
    {
        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(MAX_RECURSION_DEPTH, "20")
                .setSystemProperty(QUERY_MAX_STAGE_COUNT, "500")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(COST_ESTIMATION_WORKER_COUNT, "3")
                .build();
        @Language("SQL") String query =
                """
                WITH RECURSIVE tree(root, id) AS (
                    SELECT regionkey + 10, regionkey FROM region
                    UNION ALL
                    SELECT tree.root, n.nationkey
                    FROM nation n JOIN tree ON n.regionkey = tree.id)
                SELECT root, id FROM tree
                """;
        // The region build is replicated, then the 25-row results are partitioned.
        // Each layer peels off the branch whose residual starts with the replicated join.
        PlanNode plan = plan(session, query);
        assertThat(taggedJoins(plan)).hasSize(53)
                .allSatisfy(join -> {
                    assertThat(join.getDistributionType()).contains(PARTITIONED);
                    assertThat(searchFrom(join.getLeft()).whereIsInstanceOfAny(JoinNode.class).count()).isZero();
                    assertThat(searchFrom(join.getLeft()).whereIsInstanceOfAny(TableScanNode.class).count()).isBetween(2, 4);
                    ExchangeNode exchange = (ExchangeNode) searchFrom(join.getLeft()).where(node -> node instanceof ExchangeNode remote && remote.getScope() == REMOTE).findOnlyElement();
                    assertThat(exchange.getType()).isEqualTo(REPARTITION);
                    assertThat(exchange.getSources()).hasSize(1);
                });
        assertThat(searchFrom(plan).whereIsInstanceOfAny(TableScanNode.class).findAll())
                .hasSize(253)
                .extracting(PlanNode::getId)
                .doesNotHaveDuplicates();
        PlanNode convergence = searchFrom(plan).whereIsInstanceOfAny(WindowNode.class).findOnlyElement();
        assertThat(searchFrom(convergence).whereIsInstanceOfAny(JoinNode.class).count()).isEqualTo(21);
        assertThat(taggedJoins(convergence)).isEmpty();
        Session shallow = Session.builder(session).setSystemProperty(MAX_RECURSION_DEPTH, "4").build();
        // The two partitioned builds need 2 * 25 * (9 + 9 + 5) bytes including tags.
        assertThat(taggedJoins(plan(Session.builder(shallow).setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "1150B").build(), query))).hasSize(1);
        assertThat(taggedJoins(plan(Session.builder(shallow).setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "1149B").build(), query))).isEmpty();
        assertThat(taggedJoins(plan(Session.builder(shallow).setSystemProperty(ENABLE_STATS_CALCULATOR, "false").build(), query))).isEmpty();
        assertThat(taggedJoins(plan(Session.builder(shallow).setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED").build(), query))).isEmpty();
        Session threeBranches = Session.builder(session).setSystemProperty(MAX_RECURSION_DEPTH, "5").build();
        // Three original builds at the root, then two at the next layer.
        assertThat(taggedJoins(plan(Session.builder(threeBranches).setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "2875B").build(), query))).hasSize(2);
        assertThat(taggedJoins(plan(Session.builder(threeBranches).setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "2874B").build(), query))).hasSize(1);

        Session fourBranches = Session.builder(session).setSystemProperty(MAX_RECURSION_DEPTH, "6").build();
        List<PlanFragment> fragments = subplan(query, OPTIMIZED_AND_VALIDATED, false, fourBranches).getAllFragments();
        // Each layer has one multi-scan fragment, not a separate stage per tagged input.
        assertThat(fragments.stream()
                .filter(fragment -> fragment.getOutputPartitioningScheme().getPartitioning().getHandle().equals(FIXED_HASH_DISTRIBUTION))
                .map(fragment -> fragment.getPartitionedSources().size())
                .filter(count -> count > 1))
                .containsExactlyInAnyOrder(4, 3, 2);
        assertThat(fragments.size()).isEqualTo(46);

        // The four-branch root spends its entire budget. A fifth input is left
        // alone until a sixth arrives; that pair gets a fresh two-layer budget.
        Session fiveBranches = Session.builder(session)
                .setSystemProperty(MAX_RECURSION_DEPTH, "7")
                .setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "2300B")
                .build();
        assertThat(taggedJoins(plan(fiveBranches, query))).hasSize(1);
        Session sixBranches = Session.builder(fiveBranches).setSystemProperty(MAX_RECURSION_DEPTH, "8").build();
        assertThat(taggedJoins(plan(sixBranches, query))).hasSize(3);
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
        // Pure replicated chains still use an independent per-layer budget without a fan-in cap.
        Session replicated = Session.builder(session)
                .setSystemProperty(MAX_RECURSION_DEPTH, "6")
                .setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "3450B")
                .build();
        assertThat(taggedJoins(plan(replicated, TREE))).hasSize(5);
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
    public void testMixedResiduals()
    {
        Session session = testSessionBuilder()
                .setCatalog("mock")
                .setSchema("default")
                .setSystemProperty(COST_ESTIMATION_WORKER_COUNT, "3")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .build();
        try (var runner = new StandaloneQueryRunner(session)) {
            runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("id", BIGINT), new ColumnMetadata("parent", BIGINT)))
                    .withGetTableStatistics(table -> {
                        int rows = table.getTableName().equals("small") ? 5 : 25;
                        return TableStatistics.builder()
                                .setRowCount(Estimate.of(rows))
                                .setColumnStatistics(new MockConnectorColumnHandle("id", BIGINT), columnStats(rows))
                                .setColumnStatistics(new MockConnectorColumnHandle("parent", BIGINT), columnStats(5))
                                .build();
                    })
                    .withData(_ -> ImmutableList.of(
                            ImmutableList.of(1L, 0L),
                            ImmutableList.of(2L, 1L),
                            ImmutableList.of(2L, 1L),
                            ImmutableList.of(3L, 2L),
                            ImmutableList.of(4L, 3L),
                            ImmutableList.of(5L, 4L)))
                    .build()));
            runner.createCatalog("mock", "mock", ImmutableMap.of());
            // From the root down the two long branches are P/R/P and P/R/P/P.
            // Merge the common P/R, but leave the two different residuals intact.
            @Language("SQL") String query =
                    """
                    WITH
                    base AS (SELECT nullif(parent, 0) AS root, id FROM small),
                    a AS (SELECT base.root, e.id FROM small e JOIN base ON e.parent = base.id),
                    b AS (SELECT a.root, e.id FROM small e JOIN a ON e.parent = a.id),
                    c AS (SELECT a.root, e.id FROM edges e JOIN a ON e.parent = a.id),
                    d AS (SELECT b.root, e.id FROM edges e JOIN b ON e.parent = b.id)
                    SELECT root, id FROM base
                    UNION ALL SELECT root, id FROM a
                    UNION ALL SELECT root, id FROM b
                    UNION ALL SELECT c.root, e.id FROM edges e JOIN c ON nullif(e.parent, 0) = c.id
                    UNION ALL SELECT d.root, e.id FROM edges e JOIN d ON nullif(e.parent, 0) = d.id
                    UNION ALL SELECT root, id FROM base
                    """;
            var result = runner.executeWithPlan(session, query);
            PlanNode plan = result.queryPlan().orElseThrow().getRoot();
            assertThat(searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).count()).isEqualTo(8);
            assertThat(taggedJoins(plan))
                    .extracting(join -> join.getDistributionType().orElseThrow())
                    .containsExactlyInAnyOrder(PARTITIONED, REPLICATED);
            Session unmerged = Session.builder(session).setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED").build();
            assertThat(result.result().getMaterializedRows()).containsExactlyInAnyOrderElementsOf(runner.execute(unmerged, query).getMaterializedRows());
            Session noDynamicFilters = Session.builder(session).setSystemProperty(ENABLE_DYNAMIC_FILTERING, "false").build();
            assertThat(result.result().getMaterializedRows()).containsExactlyInAnyOrderElementsOf(runner.execute(noDynamicFilters, query).getMaterializedRows());

            // A join probe even deep in one residual must exclude the entire branch.
            var joinProbe = runner.executeWithPlan(session, query.replace("small e JOIN a", "a JOIN small e"));
            assertThat(taggedJoins(joinProbe.queryPlan().orElseThrow().getRoot())).isEmpty();

            @Language("SQL") String replicatedRoots =
                    """
                    WITH
                    base AS (SELECT nullif(parent, 0) AS root, id FROM small),
                    a AS (SELECT base.root, e.id FROM small e JOIN base ON e.parent = base.id),
                    b AS (SELECT a.root, e.id FROM small e JOIN a ON e.parent = a.id),
                    c AS (SELECT b.root, e.id FROM small e JOIN b ON e.parent = b.id),
                    d AS (SELECT c.root, e.id FROM small e JOIN c ON e.parent = c.id),
                    e AS (SELECT d.root, e.id FROM small e JOIN d ON e.parent = d.id),
                    f AS (SELECT e.root, s.id FROM small s JOIN e ON s.parent = e.id)
                    SELECT root, id FROM base
                    UNION ALL SELECT root, id FROM a
                    UNION ALL SELECT a.root, t.id FROM edges t JOIN a ON t.parent = a.id
                    UNION ALL SELECT b.root, t.id FROM edges t JOIN b ON t.parent = b.id
                    UNION ALL SELECT c.root, t.id FROM edges t JOIN c ON t.parent = c.id
                    UNION ALL SELECT d.root, t.id FROM edges t JOIN d ON t.parent = d.id
                    UNION ALL SELECT e.root, t.id FROM edges t JOIN e ON t.parent = e.id
                    UNION ALL SELECT f.root, t.id FROM edges t JOIN f ON t.parent = f.id
                    UNION ALL SELECT root, id FROM base
                    """;
            var bounded = runner.executeWithPlan(session, replicatedRoots);
            assertThat(taggedJoins(bounded.queryPlan().orElseThrow().getRoot()).stream()
                    .filter(join -> join.getDistributionType().equals(Optional.of(REPLICATED)))
                    .map(join -> searchFrom(join.getLeft()).whereIsInstanceOfAny(TableScanNode.class).count()))
                    .containsExactlyInAnyOrder(4, 2);
            assertThat(bounded.result().getMaterializedRows()).containsExactlyInAnyOrderElementsOf(runner.execute(unmerged, replicatedRoots).getMaterializedRows());
        }
    }

    private static ColumnStatistics columnStats(int distinct)
    {
        return ColumnStatistics.builder().setNullsFraction(Estimate.of(0)).setDistinctValuesCount(Estimate.of(distinct)).build();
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
