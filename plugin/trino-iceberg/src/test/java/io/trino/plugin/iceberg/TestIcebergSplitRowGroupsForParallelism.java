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
import io.trino.operator.OperatorStats;
import io.trino.spi.QueryId;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;

final class TestIcebergSplitRowGroupsForParallelism
        extends AbstractTestQueryFramework
{
    private static final int ROW_COUNT = 300_000;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return IcebergQueryRunner.builder()
                .addIcebergProperty("iceberg.file-format", "PARQUET")
                .build();
    }

    @Test
    void testResultsMatch()
    {
        String table = createTable();
        assertSplitRowGroups(table, "SELECT count(*), sum(id), count(value), sum(value), count(DISTINCT name), max(elements[2]) FROM %s");
        assertSplitRowGroups(table, "SELECT name, count(*), sum(value) FROM %s WHERE id %% 3 = 1 GROUP BY name");
        assertSplitRowGroups(table, "SELECT id, name, value, elements FROM %s WHERE id BETWEEN 65530 AND 65540 OR id > 299990");
        assertSplitRowGroups(table, "SELECT \"$path\", count(*) FROM %s GROUP BY 1");
        assertSplitRowGroups(table, "SELECT count(*) FROM %s WHERE value IS NULL");

        // count(*) is answered from file metadata, and the files are not divided
        assertQuery("SELECT count(*) FROM " + table, "VALUES " + ROW_COUNT);
        assertUpdate("DROP TABLE " + table);
    }

    @Test
    void testRowPositions()
    {
        String table = createTable();
        assertUpdate("DELETE FROM " + table + " WHERE id % 3 = 0", ROW_COUNT / 3);
        assertQuery("SELECT count(*), count(DISTINCT id), sum(id) FROM " + table, "VALUES (200000, 200000, 30000000000)");
        assertQuery("SELECT count(*) FROM " + table + " WHERE id % 3 = 0", "VALUES 0");
        assertUpdate("DROP TABLE " + table);

        table = createTable();
        assertUpdate("UPDATE " + table + " SET value = -1 WHERE id % 5 = 0", ROW_COUNT / 5);
        assertQuery("SELECT count(*), count(DISTINCT id), count_if(value = -1), count_if(value = -1 AND id % 5 <> 0) FROM " + table, "VALUES (300000, 300000, 60000, 0)");
        assertUpdate("DROP TABLE " + table);

        table = createTable();
        assertUpdate(
                "MERGE INTO " + table + " t USING (SELECT id AS x FROM " + table + " WHERE id % 4 = 1) s ON t.id = s.x " +
                        "WHEN MATCHED THEN UPDATE SET name = 'merged'",
                ROW_COUNT / 4);
        assertQuery("SELECT count(*), count(DISTINCT id), count_if(name = 'merged'), count_if(name = 'merged' AND id % 4 <> 1) FROM " + table, "VALUES (300000, 300000, 75000, 0)");
        assertUpdate("DROP TABLE " + table);
    }

    private String createTable()
    {
        String table = "test_split_row_groups_" + randomNameSuffix();
        // one writer, so that the table is one file with one row group
        Session singleWriter = Session.builder(getSession())
                .setSystemProperty("task_min_writer_count", "1")
                .setSystemProperty("task_max_writer_count", "1")
                .setSystemProperty("redistribute_writes", "false")
                .setSystemProperty("scale_writers", "false")
                .build();
        assertUpdate(
                singleWriter,
                "CREATE TABLE " + table + " AS " +
                        "SELECT x AS id, CAST(x % 1000 AS varchar) AS name, IF(x % 7 = 0, NULL, x * 3) AS value, ARRAY[x, x + 1] AS elements " +
                        "FROM (SELECT i * 1000 + j AS x FROM UNNEST(sequence(0, 299)) a(i) CROSS JOIN UNNEST(sequence(1, 1000)) b(j))",
                ROW_COUNT);
        assertQuery("SELECT count(*) FROM \"" + table + "$files\"", "VALUES 1");
        return table;
    }

    private void assertSplitRowGroups(String table, @Language("SQL") String queryTemplate)
    {
        String query = queryTemplate.formatted(table);
        Session disabled = Session.builder(getSession())
                .setCatalogSessionProperty("iceberg", "split_row_groups_for_parallelism", "false")
                .build();
        MaterializedResultWithPlan whole = getDistributedQueryRunner().executeWithPlan(disabled, query);
        MaterializedResultWithPlan divided = getDistributedQueryRunner().executeWithPlan(getSession(), query);
        MaterializedResult expected = whole.result();
        assertThat(divided.result().getMaterializedRows()).containsExactlyInAnyOrderElementsOf(expected.getMaterializedRows());
        assertThat(getScanDrivers(divided.queryId())).isGreaterThan(getScanDrivers(whole.queryId()));
    }

    private long getScanDrivers(QueryId queryId)
    {
        OperatorStats stats = getDistributedQueryRunner().getCoordinator()
                .getQueryManager()
                .getFullQueryInfo(queryId)
                .getQueryStats()
                .getOperatorSummaries()
                .stream()
                .filter(summary -> summary.getOperatorType().startsWith("TableScan") || summary.getOperatorType().startsWith("Scan"))
                .collect(onlyElement());
        return stats.getTotalDrivers();
    }
}
