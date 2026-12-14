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

import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.QualifiedObjectName;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.expression.Constant;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.ViewExpression;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.ALLOW_PUSHDOWN_INTO_CONNECTORS;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.SELECT_COLUMN;
import static io.trino.testing.TestingAccessControlManager.privilege;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestIcebergEmptyTableScans
{
    private static final Session SESSION = testSessionBuilder()
            .setCatalog("iceberg")
            .setSchema("test")
            .build();

    @Test
    public void testPinnedSnapshot(@TempDir Path directory)
    {
        try (StandaloneQueryRunner runner = new StandaloneQueryRunner(SESSION)) {
            runner.installPlugin(new TestingIcebergPlugin(directory));
            runner.createCatalog("iceberg", "iceberg");
            runner.execute("CREATE SCHEMA test");
            runner.execute("CREATE TABLE first_table (id integer)");
            runner.execute("CREATE TABLE second_table (id integer)");
            assertThat(runner.execute("SELECT summary['total-data-files'] FROM \"first_table$snapshots\"").getOnlyValue()).isEqualTo("0");
            assertThat(runner.execute("SELECT * FROM \"first_table$manifests\"").getMaterializedRows()).isEmpty();

            var empty = runner.executeWithPlan(SESSION, "SELECT id FROM first_table");
            assertThat(empty.result().getTypes()).containsExactly(INTEGER);
            assertThat(empty.result().getMaterializedRows()).isEmpty();
            assertThat(searchFrom(empty.queryPlan().orElseThrow().getRoot()).whereIsInstanceOfAny(TableScanNode.class).matches()).isFalse();

            String query =
                    """
                    SELECT count(*), sum(n) FROM (
                        SELECT count(*) n FROM first_table
                        UNION ALL
                        SELECT count(*) n FROM second_table)
                    """;
            Set<String> authorizedTables = ConcurrentHashMap.newKeySet();
            runner.getAccessControl().denyIdentityTable((_, table) -> {
                authorizedTables.add(table);
                return true;
            });
            var counts = runner.executeWithPlan(SESSION, query);
            assertThat(authorizedTables).containsExactlyInAnyOrder("first_table", "second_table");
            runner.getAccessControl().reset();
            assertThat(getOnlyElement(counts.result().getMaterializedRows()).getFields()).containsExactly(2L, 0L);
            assertThat(searchFrom(counts.queryPlan().orElseThrow().getRoot())
                    .where(node -> node instanceof TableScanNode || (node instanceof ExchangeNode exchange && exchange.getScope() == REMOTE))
                    .findAll()).isEmpty();

            Metadata metadata = runner.getPlannerContext().getMetadata();
            QualifiedObjectName name = new QualifiedObjectName("iceberg", "test", "first_table");
            Session metadataSession = testSessionBuilder(runner.getSessionPropertyManager()).build();
            IcebergTableHandle pinned = runner.inTransaction(metadataSession, session -> (IcebergTableHandle) metadata.getTableHandle(session, name).orElseThrow().connectorHandle());
            runner.execute("INSERT INTO first_table VALUES 1, 2, 3");
            runner.inTransaction(metadataSession, session -> {
                TableHandle current = metadata.getTableHandle(session, name).orElseThrow();
                TableHandle original = current.withConnectorHandle(pinned);
                assertThat(metadata.getTableProperties(session, original).getPredicate().isAll()).isTrue();
                TableHandle narrowed = metadata.applyFilter(session, original, Constraint.alwaysTrue()).orElseThrow().getHandle();
                assertThat(((IcebergTableHandle) narrowed.connectorHandle()).getEnforcedPredicate().isNone()).isTrue();
                assertThat(metadata.getTableProperties(session, narrowed).getPredicate().isNone()).isTrue();
                assertThat(metadata.applyFilter(session, narrowed, Constraint.alwaysTrue())).isEmpty();
                assertThat(metadata.getTableProperties(session, original).getPredicate().isAll()).isTrue();
                assertThat(metadata.applyFilter(session, original, new Constraint(TupleDomain.all(), Constant.TRUE, Map.of("id", metadata.getColumnHandles(session, original).get("id"))))).isEmpty();
                assertThat(metadata.applyFilter(session, current.withConnectorHandle(pinned.forAnalyze()), Constraint.alwaysTrue())).isEmpty();
                assertThat(metadata.applyFilter(session, current.withConnectorHandle(pinned.forOptimize(true, DataSize.ofBytes(100))), Constraint.alwaysTrue())).isEmpty();
                assertThat(metadata.applyFilter(session, current, Constraint.alwaysTrue())).isEmpty();
                assertThat(metadata.getTableProperties(session, current).getPredicate().isAll()).isTrue();
                return null;
            });
            assertThat(runner.execute("SELECT count(*) FROM first_table FOR VERSION AS OF " + pinned.getSnapshotId().orElseThrow()).getOnlyValue()).isEqualTo(0L);
            var mixed = runner.executeWithPlan(SESSION, query);
            assertThat(getOnlyElement(mixed.result().getMaterializedRows()).getFields()).containsExactly(2L, 3L);
            assertThat(searchFrom(mixed.queryPlan().orElseThrow().getRoot()).whereIsInstanceOfAny(TableScanNode.class).count()).isOne();

            // Deleting the data can leave a manifest with deleted entries despite a zero file count.
            runner.execute("DELETE FROM first_table");
            assertThat(runner.execute("SELECT summary['total-data-files'] FROM \"first_table$snapshots\" ORDER BY committed_at DESC LIMIT 1").getOnlyValue()).isEqualTo("0");
            assertThat(runner.execute("SELECT * FROM \"first_table$manifests\" WHERE content = 0").getMaterializedRows()).isNotEmpty();
            var deleted = runner.executeWithPlan(SESSION, "SELECT count(*) FROM first_table");
            assertThat(deleted.result().getOnlyValue()).isEqualTo(0L);
            assertThat(searchFrom(deleted.queryPlan().orElseThrow().getRoot()).whereIsInstanceOfAny(TableScanNode.class).count()).isOne();

            runner.getAccessControl().deny(privilege("second_table", SELECT_COLUMN));
            assertThatThrownBy(() -> runner.execute(query)).hasMessageContaining("Cannot select from columns").hasMessageContaining("second_table");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testEmptyScanExpressions(boolean pushdownEnabled, @TempDir Path directory)
    {
        Session session = Session.builder(SESSION)
                .setSystemProperty(ALLOW_PUSHDOWN_INTO_CONNECTORS, Boolean.toString(pushdownEnabled))
                .build();
        try (StandaloneQueryRunner runner = new StandaloneQueryRunner(session)) {
            runner.installPlugin(new TestingIcebergPlugin(directory));
            runner.createCatalog("iceberg", "iceberg");
            runner.execute("CREATE SCHEMA test");
            runner.execute("CREATE TABLE first_table (id) AS VALUES 1, 2, 3");
            runner.execute("CREATE TABLE second_table (id integer)");

            assertTrinoExceptionThrownBy(() -> runner.execute("SELECT 1 / count(*) FROM second_table"))
                    .hasErrorCode(DIVISION_BY_ZERO);
            assertThat(runner.execute("SELECT 1 / (id - id) FROM second_table").getMaterializedRows()).isEmpty();
            assertThat(runner.execute("SELECT sum(id) FROM second_table").getOnlyValue()).isNull();

            for (String table : List.of("first_table", "second_table")) {
                QualifiedObjectName name = new QualifiedObjectName("iceberg", "test", table);
                runner.getAccessControl().rowFilter(name, session.getUser(), ViewExpression.builder().expression("id < 3").build());
                runner.getAccessControl().columnMask(name, "id", session.getUser(), ViewExpression.builder().expression("NULLIF(id, 2)").build());
            }
            var mixed = runner.execute(
                    """
                    SELECT count(*), sum(rows_seen), sum(non_null_ids), sum(total) FROM (
                        SELECT count(*) rows_seen, count(id) non_null_ids, sum(id) total FROM first_table
                        UNION ALL
                        SELECT count(*) rows_seen, count(id) non_null_ids, sum(id) total FROM second_table)
                    """);
            assertThat(getOnlyElement(mixed.getMaterializedRows()).getFields()).containsExactly(2L, 2L, 1L, 1L);
        }
    }

    @Test
    public void testScanValidationAndFallback(@TempDir Path directory)
    {
        try (StandaloneQueryRunner runner = new StandaloneQueryRunner(SESSION)) {
            runner.installPlugin(new TestingIcebergPlugin(directory));
            runner.createCatalog("iceberg", "iceberg");
            runner.execute("CREATE SCHEMA test");
            runner.execute("CREATE TABLE unpartitioned (id integer)");
            runner.execute("CREATE TABLE partitioned (id integer) WITH (partitioning = ARRAY['id'])");
            Session disabled = Session.builder(SESSION)
                    .setSystemProperty(ALLOW_PUSHDOWN_INTO_CONNECTORS, "false")
                    .build();
            var scan = runner.executeWithPlan(disabled, "SELECT id FROM unpartitioned");
            assertThat(searchFrom(scan.queryPlan().orElseThrow().getRoot()).whereIsInstanceOfAny(TableScanNode.class).count()).isOne();
            Session required = Session.builder(SESSION)
                    .setCatalogSessionProperty("iceberg", "query_partition_filter_required", "true")
                    .build();
            String message = "Filter required for test.partitioned on at least one of the partition columns: id";
            assertThatThrownBy(() -> runner.execute(required, "SELECT count(*) FROM partitioned")).hasMessageContaining(message);
            assertThatThrownBy(() -> runner.execute(required, "SELECT count(*) FROM partitioned JOIN unpartitioned USING (id)")).hasMessageContaining(message);
            assertThatThrownBy(() -> runner.execute(required, "SELECT count(*) FROM unpartitioned JOIN partitioned USING (id)")).hasMessageContaining(message);
            assertThatThrownBy(() -> runner.execute(required, "SELECT id FROM unpartitioned UNION ALL SELECT id FROM partitioned")).hasMessageContaining(message);

            var join = runner.executeWithPlan(SESSION, "SELECT count(*) FROM unpartitioned JOIN partitioned USING (id)");
            assertThat(searchFrom(join.queryPlan().orElseThrow().getRoot()).whereIsInstanceOfAny(TableScanNode.class).count()).isEqualTo(2);
            var insert = runner.executeWithPlan(SESSION, "INSERT INTO partitioned SELECT id FROM unpartitioned");
            assertThat(searchFrom(insert.queryPlan().orElseThrow().getRoot()).whereIsInstanceOfAny(TableScanNode.class).count()).isOne();
            var filtered = runner.executeWithPlan(SESSION, "SELECT count(*) FROM unpartitioned WHERE id = 1");
            assertThat(searchFrom(filtered.queryPlan().orElseThrow().getRoot()).whereIsInstanceOfAny(TableScanNode.class).count()).isOne();
            var expression = runner.executeWithPlan(SESSION, "SELECT id FROM unpartitioned WHERE id % 2 = 0");
            assertThat(searchFrom(expression.queryPlan().orElseThrow().getRoot()).whereIsInstanceOfAny(TableScanNode.class).count()).isOne();
        }
    }
}
