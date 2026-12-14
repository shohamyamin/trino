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
package io.trino.plugin.iceberg;

import io.trino.Session;
import io.trino.execution.StageInfo;
import io.trino.operator.OperatorStats;
import io.trino.operator.function.TableFunctionOperator;
import io.trino.operator.table.RecursiveStep;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryFailedException;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

public class TestIcebergRecursiveStep
{
    @Language("SQL")
    private static final String QUERY =
            """
            WITH RECURSIVE chain(start_id, node_id, parent_id, hops) AS (
                SELECT id, id, parent_id, 0 FROM nodes WHERE tier >= %d
                UNION ALL
                SELECT c.start_id, n.id, n.parent_id, c.hops + 1
                FROM chain c JOIN nodes n ON n.id = c.parent_id)
            SELECT * FROM chain
            """;

    @Test
    public void testBottomUpTraversal(@TempDir Path directory)
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("iceberg")
                .setSchema("test")
                .setSystemProperty("join_distribution_type", "AUTOMATIC")
                .setSystemProperty("max_recursion_depth", "3")
                .build();
        Session unrolled = Session.builder(session)
                .setSystemProperty("join_distribution_type", "PARTITIONED")
                .build();
        try (DistributedQueryRunner runner = DistributedQueryRunner.builder(session)
                .setWorkerCount(2)
                .addCoordinatorProperty("node-scheduler.include-coordinator", "false")
                .build()) {
            runner.installPlugin(new TestingIcebergPlugin(directory));
            runner.createCatalog("iceberg", "iceberg");
            runner.execute("CREATE SCHEMA test");
            runner.execute(
                    """
                    CREATE TABLE nodes (id, parent_id, tier) AS
                    VALUES (0, NULL, 0), (1, NULL, 1), (2, 1, 2), (3, 2, 3), (4, 3, 9),
                           (5, 404, 7), (6, NULL, 7), (NULL, 0, 7), (8, 9, 6), (9, 8, 6)
                    """);
            // Duplicate both an anchor and an intermediate edge in a separate data file.
            runner.execute("INSERT INTO nodes VALUES (4, 3, 9), (2, 1, 2), (2, -1, 2)");

            for (int tier : new int[] {7, 9, 10}) {
                String query = QUERY.formatted(tier);
                MaterializedResultWithPlan indexed = runner.executeWithPlan(session, query);
                assertIndexedPlan(indexed.queryPlan().orElseThrow().getRoot());
                MaterializedResultWithPlan control = runner.executeWithPlan(unrolled, query);
                assertUnrolledPlan(control.queryPlan().orElseThrow().getRoot());
                assertThat(indexed.result().getColumnNames()).containsExactly("start_id", "node_id", "parent_id", "hops");
                assertThat(indexed.result().getTypes()).containsExactly(INTEGER, INTEGER, INTEGER, INTEGER);
                var rows = indexed.result().getMaterializedRows();
                assertThat(rows).as("tier >= %s", tier).containsExactlyInAnyOrderElementsOf(control.result().getMaterializedRows());
                if (tier == 7) {
                    assertThat(rows).containsExactlyInAnyOrderElementsOf(runner.execute(
                            """
                            VALUES (4, 4, 3, 0), (4, 4, 3, 0), (5, 5, 404, 0), (6, 6, NULL, 0), (NULL, NULL, 0, 0),
                                   (4, 3, 2, 1), (4, 3, 2, 1), (NULL, 0, NULL, 1),
                                   (4, 2, 1, 2), (4, 2, 1, 2), (4, 2, 1, 2), (4, 2, 1, 2),
                                   (4, 2, -1, 2), (4, 2, -1, 2),
                                   (4, 1, NULL, 3), (4, 1, NULL, 3), (4, 1, NULL, 3), (4, 1, NULL, 3)
                            """).getMaterializedRows());
                    assertWorkerExecution(runner, indexed);
                }
                else if (tier == 9) {
                    assertThat(rows).hasSize(14);
                }
                else {
                    assertThat(rows).isEmpty();
                }
            }

            for (Session execution : List.of(session, unrolled)) {
                QueryFailedException failure = catchThrowableOfType(QueryFailedException.class, () -> runner.execute(execution, QUERY.formatted(6)));
                assertThat(failure).hasMessage("Recursion depth limit exceeded (3). Use 'max_recursion_depth' session property to modify the limit.");
                assertThat(runner.getCoordinator().getFullQueryInfo(failure.getQueryId()).getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode());
                PlanNode plan = runner.getQueryPlan(failure.getQueryId()).getRoot();
                if (execution == session) {
                    assertIndexedPlan(plan);
                }
                else {
                    assertUnrolledPlan(plan);
                }
            }
        }
    }

    private static void assertWorkerExecution(DistributedQueryRunner runner, MaterializedResultWithPlan indexed)
    {
        // Check the tasks that deserialized and ran the handles, not just the coordinator's plan.
        String coordinator = runner.getCoordinator().getCurrentNode().getNodeIdentifier();
        List<StageInfo> stages = runner.getCoordinator().getFullQueryInfo(indexed.queryId()).getStages().orElseThrow().getStages();
        assertThat(stages)
                .filteredOn(stage -> stage.stageStats().getOperatorSummaries().stream().anyMatch(TestIcebergRecursiveStep::isTableFunction))
                .allSatisfy(stage -> assertThat(stage.tasks()).isNotEmpty().allSatisfy(task -> assertThat(task.taskStatus().nodeId()).isNotEqualTo(coordinator)))
                .flatExtracting(stage -> stage.stageStats().getOperatorSummaries())
                .filteredOn(TestIcebergRecursiveStep::isTableFunction)
                .extracting(OperatorStats::getOutputPositions)
                .containsExactlyInAnyOrder(3L, 6L, 4L);
    }

    private static boolean isTableFunction(OperatorStats stats)
    {
        return stats.getOperatorType().equals(TableFunctionOperator.class.getSimpleName());
    }

    private static void assertIndexedPlan(PlanNode plan)
    {
        assertThat(searchFrom(plan).whereIsInstanceOfAny(TableFunctionProcessorNode.class).findAll())
                .map(TableFunctionProcessorNode.class::cast)
                .allSatisfy(step -> assertThat(step.getName()).isEqualTo("$recursive_step"))
                .extracting(step -> step.getHandle().functionHandle())
                .containsExactlyInAnyOrder(new RecursiveStep.Handle(1), new RecursiveStep.Handle(2), new RecursiveStep.Handle(3));
    }

    private static void assertUnrolledPlan(PlanNode plan)
    {
        assertThat(searchFrom(plan).whereIsInstanceOfAny(TableFunctionProcessorNode.class).findAll()).isEmpty();
        assertThat(searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findAll()).hasSize(1 + 2 + 3 + 4);
    }
}
