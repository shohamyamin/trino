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
import io.trino.server.DynamicFilterService.DynamicFilterDomainStats;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.MAX_RECURSION_DEPTH;
import static io.trino.spi.predicate.Domain.multipleValues;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

public class TestIcebergRecursiveStep
{
    @Language("SQL")
    private static final String QUERY =
            """
            WITH RECURSIVE chain(start_id, node_id, parent_id, hops) AS (
                SELECT id, id, parent_id, 0 FROM nodes WHERE tier >= 9
                UNION ALL
                SELECT c.start_id, n.id, n.parent_id, c.hops + 1
                FROM chain c JOIN nodes n ON n.id = c.parent_id)
            SELECT c.* FROM chain c JOIN selected_nodes s ON c.node_id = s.id
            """;

    @Test
    public void testDynamicFilterOnRecursiveOutput(@TempDir Path directory)
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("iceberg")
                .setSchema("test")
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "AUTOMATIC")
                .setSystemProperty(MAX_RECURSION_DEPTH, "3")
                .build();
        try (DistributedQueryRunner runner = DistributedQueryRunner.builder(session)
                .setWorkerCount(2)
                .addCoordinatorProperty("node-scheduler.include-coordinator", "false")
                .build()) {
            runner.installPlugin(new TestingIcebergPlugin(directory));
            runner.createCatalog("iceberg", "iceberg");
            runner.execute("CREATE SCHEMA test");
            runner.execute("CREATE TABLE nodes (id, parent_id, tier) AS VALUES (1, NULL, 1), (22, 1, 2), (33, 22, 3), (4, 33, 9), (5, NULL, 9)");
            runner.execute("INSERT INTO nodes VALUES (4, 33, 9), (22, 1, 2)");
            // Both intermediate nodes are outside the outer join's domain but are needed to reach node 1.
            runner.execute("CREATE TABLE selected_nodes (id) AS VALUES 1, 4");
            var expected = runner.execute(
                    """
                    VALUES (4, 4, 33, 0), (4, 4, 33, 0),
                           (4, 1, NULL, 3), (4, 1, NULL, 3), (4, 1, NULL, 3), (4, 1, NULL, 3)
                    """).getMaterializedRows();

            for (boolean dynamicFiltering : new boolean[] {true, false}) {
                Session execution = Session.builder(session)
                        .setSystemProperty(ENABLE_DYNAMIC_FILTERING, Boolean.toString(dynamicFiltering))
                        .build();
                MaterializedResultWithPlan indexed = runner.executeWithPlan(execution, QUERY);
                assertWorkerExecution(runner, indexed, dynamicFiltering);
                MaterializedResultWithPlan control = runner.executeWithPlan(Session.builder(execution)
                        .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .build(), QUERY);
                PlanNode controlPlan = control.queryPlan().orElseThrow().getRoot();
                assertThat(searchFrom(controlPlan).whereIsInstanceOfAny(TableFunctionProcessorNode.class).findAll()).isEmpty();
                assertThat(searchFrom(controlPlan).whereIsInstanceOfAny(JoinNode.class).findAll()).hasSize(1 + 1 + 2 + 3 + 4);
                assertThat(indexed.result().getMaterializedRows())
                        .containsExactlyInAnyOrderElementsOf(expected)
                        .containsExactlyInAnyOrderElementsOf(control.result().getMaterializedRows());
            }
        }
    }

    private static void assertWorkerExecution(DistributedQueryRunner runner, MaterializedResultWithPlan indexed, boolean dynamicFiltering)
    {
        PlanNode plan = indexed.queryPlan().orElseThrow().getRoot();
        assertThat(searchFrom(plan).whereIsInstanceOfAny(TableFunctionProcessorNode.class).findAll())
                .map(TableFunctionProcessorNode.class::cast)
                .extracting(step -> step.getHandle().functionHandle())
                .containsExactlyInAnyOrder(new RecursiveStep.Handle(1), new RecursiveStep.Handle(2), new RecursiveStep.Handle(3));
        var info = runner.getCoordinator().getFullQueryInfo(indexed.queryId());
        var filters = info.getQueryStats().getDynamicFiltersStats();
        if (dynamicFiltering) {
            // Match the outer join's filter, not a filter from the convergence check.
            JoinNode join = (JoinNode) searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findFirst().orElseThrow();
            assertThat(join.getDynamicFilters()).hasSize(1);
            assertThat(filters.getDynamicFiltersCompleted()).isPositive();
            assertThat(filters.getDynamicFilterDomainStats())
                    .filteredOn(filter -> join.getDynamicFilters().containsKey(filter.getDynamicFilterId()))
                    .extracting(DynamicFilterDomainStats::getSimplifiedDomain)
                    .containsExactly(multipleValues(INTEGER, List.of(1L, 4L)).toString(2));
        }
        else {
            assertThat(filters.getTotalDynamicFilters()).isZero();
        }

        String coordinator = runner.getCoordinator().getCurrentNode().getNodeIdentifier();
        List<StageInfo> stages = info.getStages().orElseThrow().getStages();
        assertThat(stages)
                .filteredOn(stage -> stage.stageStats().getOperatorSummaries().stream().anyMatch(TestIcebergRecursiveStep::isTableFunction))
                .allSatisfy(stage -> assertThat(stage.tasks()).isNotEmpty().allSatisfy(task -> assertThat(task.taskStatus().nodeId()).isNotEqualTo(coordinator)))
                .flatExtracting(stage -> stage.stageStats().getOperatorSummaries())
                .filteredOn(TestIcebergRecursiveStep::isTableFunction)
                .extracting(OperatorStats::getOutputPositions)
                .containsExactlyInAnyOrder(2L, 4L, 4L);
    }

    private static boolean isTableFunction(OperatorStats stats)
    {
        return stats.getOperatorType().equals(TableFunctionOperator.class.getSimpleName());
    }
}
