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

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.spi.Page;
import io.trino.spi.SplitWeight;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.DistributedQueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Optional;
import java.util.OptionalLong;

import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;

public class TestIcebergSmallJoins
{
    @Test
    public void testSingleBucket()
    {
        var provider = new IcebergNodePartitioningProvider(TESTING_TYPE_MANAGER);
        var transaction = new ConnectorTransactionHandle() {};
        var handle = new IcebergPartitioningHandle(false, ImmutableList.of(), ImmutableList.of());
        var mapping = provider.getBucketNodeMapping(transaction, SESSION, handle).orElseThrow();
        assertThat(mapping.hasFixedMapping()).isFalse();
        assertThat(mapping.getBucketCount()).isEqualTo(1);
        assertThat(provider.getBucketFunction(transaction, SESSION, handle, ImmutableList.of(), 1).getBucket(new Page(1), 0)).isZero();
        var split = new IcebergSplit(
                "test.parquet",
                0,
                1,
                1,
                1,
                PARQUET,
                0,
                ImmutableList.of(),
                ImmutableList.of(),
                SplitWeight.standard(),
                TupleDomain.all(),
                Optional.empty(),
                OptionalLong.empty(),
                OptionalLong.empty(),
                Optional.empty());
        assertThat(provider.getSplitBucketFunction(transaction, SESSION, handle, 1).applyAsInt(split)).isZero();
    }

    @Test
    public void testColocation(@TempDir Path directory)
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("iceberg")
                .setSchema("test")
                .setSystemProperty("force_single_node_output", "true")
                .setSystemProperty("join_reordering_strategy", "NONE")
                .setSystemProperty("join_distribution_type", "BROADCAST")
                .build();
        try (DistributedQueryRunner runner = DistributedQueryRunner.builder(session)
                .setWorkerCount(2)
                .addCoordinatorProperty("node-scheduler.include-coordinator", "false")
                .build()) {
            runner.installPlugin(new TestingIcebergPlugin(directory));
            runner.createCatalog("iceberg", "iceberg");
            runner.execute("CREATE SCHEMA test");
            runner.execute("CREATE TABLE edges (a, b) AS VALUES (1, 2), (1, 2), (2, 3), (3, NULL), (NULL, 4)");
            runner.execute("INSERT INTO edges VALUES (2, 3)");
            String query =
                    """
                    SELECT x.a AS start_id, y.b AS end_id, z.b
                    FROM edges x JOIN edges y ON x.b = y.a JOIN edges z ON y.b = z.a
                    WHERE x.a > 0
                    """;
            var result = runner.executeWithPlan(session, query);
            assertThat(result.result().getColumnNames()).containsExactly("start_id", "end_id", "b");
            assertThat(result.result().getMaterializedRows())
                    .containsExactlyInAnyOrderElementsOf(runner.execute("VALUES (1, 3, NULL), (1, 3, NULL), (1, 3, NULL), (1, 3, NULL)").getMaterializedRows());
            PlanNode plan = result.queryPlan().orElseThrow().getRoot();
            assertThat(remoteExchanges(plan)).isOne();
            assertThat(searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findAll())
                    .hasSize(2)
                    .allSatisfy(node -> assertThat(((JoinNode) node).getDistributionType()).contains(PARTITIONED));
            assertThat(singleBucketScans(plan)).isEqualTo(3);

            Session partitioned = Session.builder(session).setSystemProperty("join_distribution_type", "PARTITIONED").build();
            var repartitioned = runner.executeWithPlan(partitioned, query);
            assertThat(remoteExchanges(repartitioned.queryPlan().orElseThrow().getRoot())).isOne();
            assertThat(repartitioned.result().getMaterializedRows()).containsExactlyInAnyOrderElementsOf(result.result().getMaterializedRows());

            Session exact = Session.builder(partitioned).setSystemProperty("use_exact_partitioning", "true").build();
            var exactResult = runner.executeWithPlan(exact, query);
            PlanNode exactPlan = exactResult.queryPlan().orElseThrow().getRoot();
            assertThat(remoteExchanges(exactPlan)).isGreaterThan(1);
            assertThat(singleBucketScans(exactPlan)).isZero();
            assertThat(exactResult.result().getMaterializedRows()).containsExactlyInAnyOrderElementsOf(result.result().getMaterializedRows());

            for (Session fallback : ImmutableList.of(
                    Session.builder(session).setSystemProperty("force_single_node_output", "false").build(),
                    Session.builder(session).setSystemProperty("colocated_join", "false").build(),
                    Session.builder(session).setSystemProperty("use_table_scan_node_partitioning", "false").build(),
                    Session.builder(session).setSystemProperty("use_exact_partitioning", "true").build(),
                    Session.builder(session).setSystemProperty("cost_estimation_worker_count", "3").build(),
                    Session.builder(session).setSystemProperty("retry_policy", "QUERY").build(),
                    Session.builder(session).setSystemProperty("join_max_broadcast_table_size", "100B").build(),
                    Session.builder(session).setCatalogSessionProperty("iceberg", "bucket_execution_enabled", "false").build(),
                    Session.builder(session).setCatalogSessionProperty("iceberg", "statistics_enabled", "false").build())) {
                var control = runner.executeWithPlan(fallback, query);
                assertThat(remoteExchanges(control.queryPlan().orElseThrow().getRoot()))
                        .as("session %s, %s", fallback.getSystemProperties(), fallback.getCatalogProperties())
                        .isGreaterThan(1);
                assertThat(control.result().getMaterializedRows()).containsExactlyInAnyOrderElementsOf(result.result().getMaterializedRows());
            }
            runner.execute("CREATE TABLE partitioned_edges WITH (partitioning = ARRAY['a']) AS SELECT * FROM edges");
            // Only the first join can be colocated, and only when separated from the second by an exchange.
            String mixedQuery =
                    """
                    SELECT x.a, y.b, z.b
                    FROM edges x JOIN edges y ON x.b = y.a JOIN partitioned_edges z ON y.b = z.a
                    WHERE x.a > 0
                    """;
            var mixed = runner.executeWithPlan(partitioned, mixedQuery);
            PlanNode mixedPlan = mixed.queryPlan().orElseThrow().getRoot();
            assertThat(remoteExchanges(mixedPlan)).isGreaterThan(1);
            assertThat(singleBucketScans(mixedPlan)).isEqualTo(2);
            assertThat(mixed.result().getMaterializedRows()).containsExactlyInAnyOrderElementsOf(result.result().getMaterializedRows());

            var mixedBroadcast = runner.executeWithPlan(session, mixedQuery);
            assertThat(singleBucketScans(mixedBroadcast.queryPlan().orElseThrow().getRoot())).isZero();
            assertThat(mixedBroadcast.result().getMaterializedRows()).containsExactlyInAnyOrderElementsOf(result.result().getMaterializedRows());

            for (String unsupported : ImmutableList.of(
                    "SELECT x.a, y.b FROM edges x LEFT JOIN edges y ON x.b = y.a",
                    "SELECT x.a, y.b FROM edges x JOIN edges y ON x.b < y.a",
                    "SELECT x.a, y.b FROM edges x JOIN partitioned_edges y ON x.b = y.a")) {
                var control = runner.executeWithPlan(session, unsupported);
                assertThat(remoteExchanges(control.queryPlan().orElseThrow().getRoot())).as(unsupported).isGreaterThan(1);
            }

            // Both inputs are small, but the many-to-many join output is not.
            runner.execute("CREATE TABLE repeated_keys AS SELECT n % 2 AS k, n AS v FROM UNNEST(sequence(1, 1000)) t(n)");
            Session planningSession = session.toSessionRepresentation().toSession(runner.getSessionPropertyManager());
            PlanNode expandingJoin = runner.inTransaction(planningSession, transaction -> runner.createPlan(
                    transaction,
                    "SELECT x.v, y.v FROM repeated_keys x JOIN repeated_keys y ON x.k = y.k").getRoot());
            assertThat(remoteExchanges(expandingJoin)).isGreaterThan(1);
        }
    }

    private static int remoteExchanges(PlanNode root)
    {
        return searchFrom(root).where(node -> node instanceof ExchangeNode exchange && exchange.getScope() == REMOTE).count();
    }

    private static int singleBucketScans(PlanNode root)
    {
        return searchFrom(root)
                .where(node -> node instanceof TableScanNode scan &&
                        scan.isUseConnectorNodePartitioning() &&
                        ((IcebergTableHandle) scan.getTable().connectorHandle()).getTablePartitioning().orElseThrow().partitioningColumns().isEmpty())
                .count();
    }
}
