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
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.metadata.QualifiedObjectName;
import io.trino.operator.table.RecursiveTraversal;
import io.trino.spi.Page;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.function.table.TableFunctionDataProcessor;
import io.trino.spi.function.table.TableFunctionProcessorState.Processed;
import io.trino.spi.security.ViewExpression;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.QueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.function.table.TableFunctionProcessorState.Finished.FINISHED;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.TransactionBuilder.transaction;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
public class TestRecursiveTraversal
{
    @Language("SQL")
    private static final String QUERY =
            """
            WITH RECURSIVE subtree(root_id, node_id, depth) AS (
                SELECT id, id, 0 FROM nodes WHERE tier = 7
                UNION ALL
                SELECT s.root_id, n.id, s.depth + 1
                FROM subtree s JOIN nodes n ON n.parent_id = s.node_id)
            SELECT * FROM subtree
            """;

    private final QueryAssertions assertions = new QueryAssertions(testSessionBuilder()
            .setCatalog("snapshot")
            .setSchema("test")
            .setSystemProperty("max_recursion_depth", "2")
            .build());

    public TestRecursiveTraversal()
    {
        QueryRunner runner = assertions.getQueryRunner();
        runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withName("iceberg")
                .withGetColumns(_ -> ImmutableList.of(
                        new ColumnMetadata("id", INTEGER),
                        new ColumnMetadata("parent_id", INTEGER),
                        new ColumnMetadata("tier", INTEGER)))
                .withGetTableStatistics(table -> switch (table.getTableName()) {
                    case "unknown" -> TableStatistics.empty();
                    case "wide" -> new TableStatistics(Estimate.of(20_000), ImmutableMap.of());
                    default -> new TableStatistics(Estimate.of(6), ImmutableMap.of());
                })
                .withData(table -> {
                    if (table.getTableName().equals("wide")) {
                        return IntStream.range(0, 20_000)
                                .mapToObj(id -> ImmutableList.of(id, id == 0 ? -1 : 0, id == 0 ? 7 : 8))
                                .collect(toImmutableList());
                    }
                    return ImmutableList.of(
                            ImmutableList.of(1, -1, 7),
                            ImmutableList.of(1, -1, 7),
                            ImmutableList.of(2, 1, 8),
                            ImmutableList.of(2, 1, 8),
                            ImmutableList.of(3, 2, 9),
                            ImmutableList.of(4, 4, 10));
                })
                .build()));
        runner.createCatalog("snapshot", "iceberg", ImmutableMap.of());
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testDuplicatePathsAndExactDepthLimit()
    {
        PlanNode plan = plan(assertions.getDefaultSession(), QUERY);
        assertThat(searchFrom(plan).whereIsInstanceOfAny(TableFunctionProcessorNode.class).findAll()).hasSize(1);
        assertThat(searchFrom(plan).whereIsInstanceOfAny(TableScanNode.class).findAll()).hasSize(2);
        assertThat(assertions.query(QUERY)).matches(
                """
                VALUES (1, 1, 0), (1, 1, 0),
                       (1, 2, 1), (1, 2, 1), (1, 2, 1), (1, 2, 1),
                       (1, 3, 2), (1, 3, 2), (1, 3, 2), (1, 3, 2)
                """);
        assertThat(assertions.query(QUERY.replace("tier = 7", "tier = 0"))).returnsEmptyResult();
    }

    @Test
    public void testMultipleReferences()
    {
        String query = QUERY.replace("SELECT * FROM subtree",
                """
                SELECT count(*)
                FROM (SELECT root_id FROM subtree WHERE depth = 1) l
                FULL OUTER JOIN (SELECT root_id FROM subtree WHERE depth = 2) r ON l.root_id = r.root_id
                """);
        assertThat(searchFrom(plan(assertions.getDefaultSession(), query)).whereIsInstanceOfAny(TableFunctionProcessorNode.class).findAll()).hasSize(2);
        assertThat(assertions.query(query)).matches("VALUES BIGINT '16'");
    }

    @Test
    public void testResumeAcrossBatches()
    {
        String query = QUERY.replace("nodes", "wide").replace("SELECT *", "SELECT count(*), sum(node_id), sum(depth)");
        assertThat(assertions.query(query)).matches("VALUES (BIGINT '20000', BIGINT '199990000', BIGINT '19999')");
    }

    @Test
    public void testNonConvergence()
    {
        assertThat(assertions.query(QUERY.replace("tier = 7", "tier = 10")))
                .failure()
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessage("Recursion depth limit exceeded (2). Use 'max_recursion_depth' session property to modify the limit.");
    }

    @Test
    public void testNullKeys()
    {
        AtomicLong memory = new AtomicLong();
        TableFunctionDataProcessor processor = new RecursiveTraversal().getDataProcessor(SESSION, new RecursiveTraversal.Handle(2), memory::set);
        Page input = rowPagesBuilder(BOOLEAN, INTEGER, INTEGER)
                .row(false, null, 9L)
                .row(false, 0L, null)
                .row(true, null, null)
                .row(true, null, 0L)
                .buildPage();
        assertThat(((Processed) processor.process(ImmutableList.of(Optional.of(input)))).isUsedInput()).isTrue();
        assertThat(memory.get()).isPositive();
        Page result = ((Processed) processor.process(null)).getResult();
        assertThat(result.getPositionCount()).isEqualTo(3);
        assertThat(result.getBlock(0).isNull(0)).isTrue();
        assertThat(result.getBlock(1).isNull(0)).isTrue();
        assertThat(INTEGER.getInt(result.getBlock(0), 2)).isZero();
        assertThat(result.getBlock(1).isNull(2)).isTrue();
        assertThat(INTEGER.getInt(result.getBlock(2), 2)).isOne();
        assertThat(processor.process(null)).isSameAs(FINISHED);
    }

    @Test
    public void testFallback()
    {
        for (String query : ImmutableList.of(
                QUERY.replace("UNION ALL", "UNION DISTINCT"),
                QUERY.replace("s.depth + 1", "s.depth + 2"),
                QUERY.replace("s.root_id", "s.node_id"),
                QUERY.replace("s.node_id)", "s.node_id AND n.id <> 2)"),
                QUERY.replace("n.parent_id", "CAST(n.parent_id AS bigint)"),
                QUERY.replace("JOIN nodes", "JOIN other_nodes"),
                QUERY.replace("tier = 7", "random() < 0.5"),
                QUERY.replace("nodes", "unknown"))) {
            assertFallback(assertions.getDefaultSession(), query);
        }
        assertFallback(assertions.sessionBuilder().setSystemProperty("join_max_broadcast_table_size", "1B").build(), QUERY);
        QueryRunner runner = assertions.getQueryRunner();
        runner.getAccessControl().rowFilter(
                new QualifiedObjectName("snapshot", "test", "nodes"),
                assertions.getDefaultSession().getUser(),
                ViewExpression.builder().expression("id <> 2").build());
        try {
            assertFallback(assertions.getDefaultSession(), QUERY);
            assertThat(assertions.query(QUERY)).matches("VALUES (1, 1, 0), (1, 1, 0)");
            runner.getAccessControl().reset();
            runner.getAccessControl().columnMask(
                    new QualifiedObjectName("snapshot", "test", "nodes"),
                    "parent_id",
                    assertions.getDefaultSession().getUser(),
                    ViewExpression.builder().expression("-parent_id").build());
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
