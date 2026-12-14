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
import io.trino.execution.QueryInfo;
import io.trino.execution.StagesInfo;
import io.trino.server.DynamicFilterService.DynamicFilterDomainStats;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.testing.DistributedQueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_MAX_BROADCAST_TABLE_SIZE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.MAX_RECURSION_DEPTH;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

public class TestIcebergTaggedJoinLayers
{
    @Test
    public void testRecursiveBroadcast(@TempDir Path directory)
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("iceberg")
                .setSchema("test")
                .setSystemProperty(MAX_RECURSION_DEPTH, "3")
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "true")
                .build();
        try (DistributedQueryRunner runner = DistributedQueryRunner.builder(session)
                .setWorkerCount(2)
                .addCoordinatorProperty("node-scheduler.include-coordinator", "false")
                .build()) {
            runner.installPlugin(new TestingIcebergPlugin(directory));
            runner.createCatalog("iceberg", "iceberg");
            runner.execute("CREATE SCHEMA test");
            // Split duplicate edges across files. Node 2 is both a root and a child of root 1.
            runner.execute("CREATE TABLE edges (parent, id) AS VALUES (0, 1), (1, 2)");
            runner.execute("INSERT INTO edges VALUES (0, 2), (1, 2)");
            runner.execute("INSERT INTO edges VALUES (2, 3), (2, 5)");
            runner.execute("INSERT INTO edges VALUES (3, 4)");

            @Language("SQL") String query =
                    """
                    WITH RECURSIVE tree(root, id) AS (
                        SELECT id, id FROM edges WHERE parent = 0
                        UNION ALL
                        SELECT tree.root, e.id FROM tree JOIN edges e ON tree.id = e.parent)
                    SELECT root, id FROM tree
                    """;
            var result = runner.executeWithPlan(session, query);
            List<JoinNode> tagged = taggedJoins(result.queryPlan().orElseThrow().getRoot());
            assertThat(tagged).hasSize(2)
                    .allSatisfy(join -> assertThat(join.getDistributionType()).contains(REPLICATED));

            QueryInfo info = runner.getCoordinator().getFullQueryInfo(result.queryId());
            assertThat(info.getQueryStats().getOperatorSummaries())
                    .anyMatch(operator -> operator.getPhysicalInputPositions() > 0 && operator.getTotalDrivers() > 1);
            var workers = runner.getServers().stream()
                    .filter(server -> !server.isCoordinator())
                    .map(server -> server.getCurrentNode().getNodeIdentifier())
                    .toList();
            assertThat(workers).hasSize(2);
            assertThat(StagesInfo.getAllStages(info.getStages()).stream()
                    .flatMap(stage -> stage.tasks().stream())
                    .filter(task -> task.stats().physicalInputPositions() > 0)
                    .map(task -> task.taskStatus().nodeId())
                    .distinct())
                    .containsExactlyInAnyOrderElementsOf(workers);

            var taggedFilters = tagged.stream()
                    .flatMap(join -> join.getDynamicFilters().keySet().stream())
                    .toList();
            assertThat(taggedFilters).isNotEmpty();
            var filters = info.getQueryStats().getDynamicFiltersStats();
            assertThat(filters.getDynamicFiltersCompleted()).isEqualTo(filters.getTotalDynamicFilters());
            assertThat(filters.getDynamicFilterDomainStats())
                    .extracting(DynamicFilterDomainStats::getDynamicFilterId)
                    .containsAll(taggedFilters);

            Session smallBudget = Session.builder(session).setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "1B").build();
            var control = runner.executeWithPlan(smallBudget, query);
            assertThat(taggedJoins(control.queryPlan().orElseThrow().getRoot())).isEmpty();
            assertThat(result.result().getMaterializedRows())
                    .containsExactlyInAnyOrderElementsOf(control.result().getMaterializedRows())
                    .containsExactlyInAnyOrderElementsOf(runner.execute(
                            """
                            VALUES (1, 1), (1, 2), (1, 2), (1, 3), (1, 3), (1, 5), (1, 5), (1, 4), (1, 4),
                                   (2, 2), (2, 3), (2, 5), (2, 4)
                            """).getMaterializedRows());
        }
    }

    private static List<JoinNode> taggedJoins(PlanNode root)
    {
        // The SQL has one equality per join. A second equality isolates the merged branches.
        return searchFrom(root).where(node -> node instanceof JoinNode join && join.getCriteria().size() == 2).findAll().stream()
                .map(JoinNode.class::cast)
                .toList();
    }
}
