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
package io.trino.sql.query;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.RowPagesBuilder;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.metadata.QualifiedObjectName;
import io.trino.operator.table.RecursiveStep;
import io.trino.spi.Page;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.function.table.TableFunctionDataProcessor;
import io.trino.spi.function.table.TableFunctionProcessorState;
import io.trino.spi.function.table.TableFunctionProcessorState.Blocked;
import io.trino.spi.function.table.TableFunctionProcessorState.Processed;
import io.trino.spi.security.ViewExpression;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.QueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.function.table.TableFunctionProcessorState.Finished.FINISHED;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.TransactionBuilder.transaction;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
public class TestRecursiveStep
{
    @Language("SQL")
    private static final String QUERY =
            """
            WITH RECURSIVE chain(start_id, node_id, parent_id, hops) AS (
                SELECT id, id, parent, 0 FROM nodes WHERE tier >= 7
                UNION ALL
                SELECT c.start_id, n.id, n.parent, c.hops + 1
                FROM chain c JOIN nodes n ON n.id = c.parent_id)
            SELECT * FROM chain
            """;

    private final QueryAssertions assertions = new QueryAssertions(testSessionBuilder()
            .setCatalog("mock")
            .setSchema("test")
            .setSystemProperty("max_recursion_depth", "2")
            .build());

    public TestRecursiveStep()
    {
        AtomicInteger scan = new AtomicInteger();
        QueryRunner runner = assertions.getQueryRunner();
        runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withGetColumns(_ -> ImmutableList.of(
                        new ColumnMetadata("id", INTEGER),
                        new ColumnMetadata("parent", INTEGER),
                        new ColumnMetadata("tier", INTEGER)))
                .withGetTableStatistics(table -> switch (table.getTableName()) {
                    case "unknown" -> TableStatistics.empty();
                    case "wide" -> new TableStatistics(Estimate.of(20_002), ImmutableMap.of());
                    case "at_capacity" -> new TableStatistics(Estimate.of(805_306_368), ImmutableMap.of());
                    case "over_capacity" -> new TableStatistics(Estimate.of(805_306_369), ImmutableMap.of());
                    default -> new TableStatistics(Estimate.of(6), ImmutableMap.of());
                })
                .withData(table -> switch (table.getTableName()) {
                    case "wide", "underestimated" -> ImmutableList.<List<?>>builder()
                            .add(ImmutableList.of(3, 2, 7), ImmutableList.of(1, -1, 1))
                            .addAll(nCopies(20_000, ImmutableList.of(2, 1, 2)))
                            .build();
                    case "changing" -> {
                        int version = scan.incrementAndGet();
                        yield ImmutableList.of(
                                ImmutableList.of(100 + version, 1, 7),
                                ImmutableList.of(1, 2, 1),
                                ImmutableList.of(2, 100 + version, 1));
                    }
                    default -> ImmutableList.of(
                            ImmutableList.of(3, 2, 7),
                            ImmutableList.of(3, 2, 7),
                            ImmutableList.of(2, 1, 2),
                            ImmutableList.of(2, 1, 2),
                            ImmutableList.of(1, -1, 1),
                            ImmutableList.of(4, 4, 6));
                })
                .build()));
        runner.createCatalog("mock", "mock", ImmutableMap.of());
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testDistributedPlan()
    {
        PlanNode plan = plan(assertions.getDefaultSession(), QUERY);
        List<PlanNode> steps = searchFrom(plan).whereIsInstanceOfAny(TableFunctionProcessorNode.class).findAll();
        assertThat(steps).hasSize(2);
        // Depths 0, 1, 2 and the unmodified convergence check at 3.
        assertThat(searchFrom(plan).whereIsInstanceOfAny(TableScanNode.class).findAll()).hasSize(1 + 2 + 3 + 4);
        for (PlanNode step : steps) {
            int depth = ((RecursiveStep.Handle) ((TableFunctionProcessorNode) step).getHandle().functionHandle()).depth();
            assertThat(searchFrom(step).whereIsInstanceOfAny(TableScanNode.class).findAll()).hasSize(depth + 1);
            assertThat(searchFrom(step).where(node -> node instanceof ExchangeNode exchange && exchange.getScope() == REMOTE).findAll())
                    .singleElement()
                    .satisfies(node -> assertThat(((ExchangeNode) node).getType()).isEqualTo(GATHER));
        }
    }

    @Test
    public void testDuplicatesAndExactDepthLimit()
    {
        assertThat(assertions.query(QUERY)).matches(
                """
                VALUES (3, 3, 2, 0), (3, 3, 2, 0),
                       (3, 2, 1, 1), (3, 2, 1, 1), (3, 2, 1, 1), (3, 2, 1, 1),
                       (3, 1, -1, 2), (3, 1, -1, 2), (3, 1, -1, 2), (3, 1, -1, 2)
                """);
        assertThat(assertions.query(QUERY.replace("tier >= 7", "tier >= 8"))).returnsEmptyResult();
        assertThat(assertions.query("SELECT count(*) FROM (" + QUERY + " WHERE hops = 2 LIMIT 1)")).matches("VALUES BIGINT '1'");
    }

    @Test
    public void testIndependentScans()
    {
        String query = QUERY.replace("nodes", "changing")
                .replace("SELECT *", "SELECT count(DISTINCT start_id), count_if(hops = 2 AND start_id <> parent_id)");
        assertThat(assertions.query(query)).matches("VALUES (BIGINT '3', BIGINT '1')");
    }

    @Test
    public void testResumableFanout()
    {
        String query = QUERY.replace("nodes", "wide").replace("SELECT *", "SELECT count(*), sum(node_id), sum(hops)");
        assertThat(assertions.query(query)).matches("VALUES (BIGINT '40001', BIGINT '60003', BIGINT '60000')");
    }

    @Test
    public void testPerLevelIndexCapacity()
    {
        Session session = assertions.sessionBuilder()
                .setSystemProperty("max_recursion_depth", "1")
                .setSystemProperty("join_max_broadcast_table_size", "160GB")
                .setSystemProperty("query_max_memory", "320GB")
                .setSystemProperty("query_max_total_memory", "320GB")
                .setSystemProperty("query_max_memory_per_node", "320GB")
                .build();
        assertThat(searchFrom(plan(session, QUERY.replace("nodes", "at_capacity"))).whereIsInstanceOfAny(TableFunctionProcessorNode.class).findAll()).hasSize(1);
        assertFallback(session, QUERY.replace("nodes", "over_capacity"));
    }

    @Test
    public void testUnderestimatedInput()
    {
        // The connector estimates six rows but supplies 20,002. Capacity must follow actual input.
        String query = QUERY.replace("nodes", "underestimated").replace("SELECT *", "SELECT count(*), sum(hops)");
        Session session = assertions.sessionBuilder().setSystemProperty("query_max_memory_per_node", "128MB").build();
        assertThat(searchFrom(plan(session, query)).whereIsInstanceOfAny(TableFunctionProcessorNode.class).findAll()).hasSize(2);
        assertThat(assertions.query(session, query)).matches("VALUES (BIGINT '40001', BIGINT '60000')");
        assertFallback(assertions.sessionBuilder().setSystemProperty("query_max_memory_per_node", "4MB").build(), query);
    }

    @Test
    public void testMemoryReservationBeforeGrowth()
    {
        AtomicLong limit = new AtomicLong(Long.MAX_VALUE);
        AtomicLong reserved = new AtomicLong();
        AtomicLong peak = new AtomicLong();
        TableFunctionDataProcessor processor = new RecursiveStep().getDataProcessor(SESSION, new RecursiveStep.Handle(1), bytes -> {
            if (bytes > limit.get()) {
                throw new IllegalStateException("insufficient memory");
            }
            peak.accumulateAndGet(bytes, Math::max);
            reserved.set(bytes);
        });
        List<Optional<Page>> input = ImmutableList.of(Optional.of(rowPagesBuilder(INTEGER, INTEGER, INTEGER)
                .row(0L, 3L, 1L)
                .row(1L, 1L, null)
                .buildPage()));
        limit.set(reserved.get());
        assertThatThrownBy(() -> processor.process(input)).hasMessage("insufficient memory");
        limit.set(Long.MAX_VALUE);
        assertThat(((Processed) processor.process(input)).isUsedInput()).isTrue();
        RowPagesBuilder rows = rowPagesBuilder(INTEGER, INTEGER, INTEGER);
        for (int i = 0; i < 64; i++) {
            rows.row(1L, 2L, null);
        }
        List<Optional<Page>> more = ImmutableList.of(Optional.of(rows.buildPage()));
        limit.set(reserved.get());
        assertThatThrownBy(() -> processor.process(more)).hasMessage("insufficient memory");
        limit.set(Long.MAX_VALUE);
        assertThat(((Processed) processor.process(more)).isUsedInput()).isTrue();
        assertThat(peak.get()).isGreaterThan(reserved.get());
        limit.set(reserved.get());
        assertThatThrownBy(() -> processor.process(null)).hasMessage("insufficient memory");
        limit.set(Long.MAX_VALUE);
        assertThat(processor.process(null)).isInstanceOf(Blocked.class);
        assertThat(((Processed) processor.process(null)).getResult().getPositionCount()).isOne();
    }

    @Test
    public void testResumePastDeadPrefixes()
    {
        TableFunctionDataProcessor processor = new RecursiveStep().getDataProcessor(SESSION, new RecursiveStep.Handle(2), _ -> {});
        RowPagesBuilder rows = rowPagesBuilder(INTEGER, INTEGER, INTEGER);
        for (int i = 0; i < MAX_BATCH_SIZE; i++) {
            rows.row(0L, 1L, 2L);
        }
        Page page = rows.row(0L, 9L, 3L)
                .row(1L, 2L, 4L)
                .row(1L, 3L, 5L)
                .row(2L, 5L, null)
                .buildPage();
        List<Optional<Page>> input = ImmutableList.of(Optional.of(page));
        assertThat(processor.process(input)).isInstanceOf(Blocked.class);
        assertThat(((Processed) processor.process(input)).isUsedInput()).isTrue();
        TableFunctionProcessorState state = processor.process(null);
        int yields = 0;
        while (state instanceof Blocked && yields < 10) {
            state = processor.process(null);
            yields++;
        }
        assertThat(yields).isGreaterThan(2);
        Page result = ((Processed) state).getResult();
        assertThat(result.getPositionCount()).isOne();
        assertThat(INTEGER.getInt(result.getBlock(0), 0)).isEqualTo(9);
        assertThat(processor.process(null)).isSameAs(FINISHED);
    }

    @Test
    public void testCycle()
    {
        assertThat(assertions.query(QUERY.replace("tier >= 7", "tier >= 6")))
                .failure()
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessage("Recursion depth limit exceeded (2). Use 'max_recursion_depth' session property to modify the limit.");
    }

    @Test
    public void testNullsAndIndependentLevels()
    {
        AtomicLong memory = new AtomicLong();
        TableFunctionDataProcessor processor = new RecursiveStep().getDataProcessor(SESSION, new RecursiveStep.Handle(2), memory::set);
        Page input = rowPagesBuilder(INTEGER, INTEGER, INTEGER)
                .row(2L, 1L, null)
                .row(2L, 0L, 2L)
                .row(1L, 0L, 1L)
                .row(1L, 0L, null)
                .row(1L, null, 0L)
                .row(2L, null, 5L)
                .row(0L, 5L, null)
                .row(0L, null, 0L)
                .buildPage();
        assertThat(((Processed) processor.process(ImmutableList.of(Optional.of(input)))).isUsedInput()).isTrue();
        long buffered = memory.get();
        assertThat(buffered).isPositive();
        assertThat(processor.process(null)).isInstanceOf(Blocked.class);
        assertThat(memory.get()).isLessThan(buffered);
        Page result = ((Processed) processor.process(null)).getResult();
        assertThat(result.getPositionCount()).isOne();
        assertThat(result.getBlock(0).isNull(0)).isTrue();
        assertThat(INTEGER.getInt(result.getBlock(1), 0)).isOne();
        assertThat(result.getBlock(2).isNull(0)).isTrue();
        assertThat(processor.process(null)).isSameAs(FINISHED);
    }

    @Test
    public void testIncompatibleExecutionModes()
    {
        for (String property : ImmutableList.of("spill_enabled", "force_spilling_join", "resource_overcommit")) {
            assertFallback(assertions.sessionBuilder().setSystemProperty(property, "true").build(), QUERY);
        }
        for (String policy : ImmutableList.of("QUERY", "TASK")) {
            assertFallback(assertions.sessionBuilder().setSystemProperty("retry_policy", policy).build(), QUERY);
        }
        for (String distribution : ImmutableList.of("PARTITIONED", "BROADCAST")) {
            assertFallback(assertions.sessionBuilder().setSystemProperty("join_distribution_type", distribution).build(), QUERY);
        }
        assertFallback(assertions.sessionBuilder().setSystemProperty("execution_policy", "all-at-once").build(), QUERY);
    }

    @Test
    public void testFallback()
    {
        for (String query : ImmutableList.of(
                QUERY.replace("UNION ALL", "UNION DISTINCT"),
                QUERY.replace("c.hops + 1", "c.hops + 2"),
                QUERY.replace("c.start_id", "c.node_id"),
                QUERY.replace("c.parent_id)", "c.parent_id AND n.id <> 2)"),
                QUERY.replace("n.id =", "CAST(n.id AS bigint) ="),
                QUERY.replace("tier >= 7", "tier > 7"),
                QUERY.replace("nodes", "unknown"))) {
            assertFallback(assertions.getDefaultSession(), query);
        }
        assertFallback(assertions.sessionBuilder().setSystemProperty("join_max_broadcast_table_size", "1B").build(), QUERY);
        for (String property : ImmutableList.of("query_max_memory", "query_max_memory_per_node", "query_max_total_memory")) {
            assertFallback(assertions.sessionBuilder().setSystemProperty(property, "16MB").build(), QUERY.replace("nodes", "wide"));
        }
        QueryRunner runner = assertions.getQueryRunner();
        QualifiedObjectName table = new QualifiedObjectName("mock", "test", "nodes");
        String user = assertions.getDefaultSession().getUser();
        try {
            runner.getAccessControl().rowFilter(table, user, ViewExpression.builder().expression("id <> 2").build());
            assertFallback(assertions.getDefaultSession(), QUERY);
            runner.getAccessControl().reset();
            runner.getAccessControl().columnMask(table, "parent", user, ViewExpression.builder().expression("-parent").build());
            assertFallback(assertions.getDefaultSession(), QUERY);
        }
        finally {
            runner.getAccessControl().reset();
        }
    }

    private void assertFallback(Session session, String query)
    {
        assertThat(searchFrom(plan(session, query)).whereIsInstanceOfAny(TableFunctionProcessorNode.class).findFirst()).as(query).isEmpty();
    }

    private PlanNode plan(Session session, String query)
    {
        QueryRunner runner = assertions.getQueryRunner();
        return transaction(runner.getTransactionManager(), runner.getPlannerContext().getMetadata(), runner.getAccessControl())
                .execute(session, transactionSession -> {
                    return runner.createPlan(transactionSession, query).getRoot();
                });
    }
}
