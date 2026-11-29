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
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.util.Arrays;
import java.util.List;

import static io.trino.plugin.iceberg.IcebergQueryRunner.ICEBERG_CATALOG;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@Execution(SAME_THREAD)
public class TestIcebergTopNDynamicFilter
        extends AbstractTestQueryFramework
{
    private static final int ROWS = 8000;
    private static final int ROW_GROUP_ROWS = 1000;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return IcebergQueryRunner.builder()
                .addIcebergProperty("iceberg.file-format", "PARQUET")
                .build();
    }

    @Test
    public void testTopNPrunesRowGroups()
    {
        String table = createSortedTable("test_topn_row_groups", "x AS key");
        try {
            String sql = "SELECT key FROM " + table + " ORDER BY key LIMIT 3";
            assertQueryStats(
                    withoutDynamicFiltering(),
                    sql,
                    stats -> assertThat(stats.getPhysicalInputPositions()).isEqualTo(ROWS),
                    result -> assertThat(result.getOnlyColumn()).containsExactly(1L, 2L, 3L));
            // One split reads every row group of the file, the first row group tightens the boundary for the others
            assertQueryStats(
                    withSingleSplit(),
                    sql,
                    stats -> assertThat(stats.getPhysicalInputPositions()).isEqualTo(ROW_GROUP_ROWS),
                    result -> assertThat(result.getOnlyColumn()).containsExactly(1L, 2L, 3L));
            // Ascending data read in descending order gets no pruning, every row group has a larger value
            assertQueryStats(
                    withSingleSplit(),
                    "SELECT key FROM " + table + " ORDER BY key DESC LIMIT 3",
                    stats -> assertThat(stats.getPhysicalInputPositions()).isEqualTo(ROWS),
                    result -> assertThat(result.getOnlyColumn()).containsExactly(8000L, 7999L, 7998L));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + table);
        }
        String descending = createSortedTable("test_topn_descending", "8001 - x AS key");
        try {
            assertQueryStats(
                    withSingleSplit(),
                    "SELECT key FROM " + descending + " ORDER BY key DESC LIMIT 3",
                    stats -> assertThat(stats.getPhysicalInputPositions()).isEqualTo(ROW_GROUP_ROWS),
                    result -> assertThat(result.getOnlyColumn()).containsExactly(8000L, 7999L, 7998L));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + descending);
        }
    }

    @Test
    public void testTopNPrunesRowGroupsForScalarTypes()
    {
        String table = "test_topn_prune_types_" + randomNameSuffix();
        assertUpdate(
                writeSession(),
                """
                CREATE TABLE %s AS SELECT x AS id,
                    x > 4000 AS flag, CAST(x AS integer) AS i, CAST(x AS real) AS r, CAST(x AS double) AS d,
                    CAST(x AS decimal(8,2)) AS short_decimal, CAST(x AS decimal(30,2)) AS long_decimal,
                    date_add('day', x, DATE '1960-01-01') AS dt,
                    CAST(date_add('second', x, TIMESTAMP '2020-01-01 00:00:00') AS timestamp(6)) AS ts,
                    CAST(date_add('second', x, TIMESTAMP '2020-01-01 00:00:00 UTC') AS timestamp(6) with time zone) AS tstz,
                    from_unixtime(x) AS tstz3,
                    lpad(CAST(x AS varchar), 5, '0') AS str,
                    to_big_endian_64(x) AS bin
                FROM UNNEST(sequence(1, ROWS)) t(x)
                """.replace("%s", table).replace("ROWS", String.valueOf(ROWS)),
                ROWS);
        try {
            for (String key : List.of("id", "i", "r", "d", "short_decimal", "long_decimal", "dt", "ts", "tstz", "tstz3", "str")) {
                assertQueryStats(
                        withSingleSplit(),
                        "SELECT " + key + " FROM " + table + " ORDER BY " + key + " LIMIT 3",
                        stats -> assertThat(stats.getPhysicalInputPositions()).as(key).isEqualTo(ROW_GROUP_ROWS),
                        result -> assertThat(result.getRowCount()).isEqualTo(3));
            }
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testTopNThroughFilterAndProject()
    {
        String table = createSortedTable("test_topn_filter_project", "x AS key, x % 7 AS m");
        try {
            // The boundary only comes from rows that pass the filter
            assertQueryStats(
                    withSingleSplit(),
                    "SELECT key + 1 AS next_key, k FROM (SELECT key, key AS k FROM " + table + " WHERE m = 3) ORDER BY k LIMIT 3",
                    stats -> assertThat(stats.getPhysicalInputPositions()).isEqualTo(ROW_GROUP_ROWS),
                    result -> assertThat(result.getMaterializedRows()).hasSize(3));
            assertThat(computeActual(withSingleSplit(), "SELECT key FROM " + table + " WHERE m = 3 ORDER BY key LIMIT 3").getOnlyColumn())
                    .containsExactly(3L, 10L, 17L);
            // Fewer rows pass the filter than the limit in the first row groups
            assertThat(computeActual(withSingleSplit(), "SELECT key FROM " + table + " WHERE key > 7500 AND m = 3 ORDER BY key DESC LIMIT 3").getOnlyColumn())
                    .containsExactly(7997L, 7990L, 7983L);
            // The sort key is computed, there is nothing to prune
            assertQueryStats(
                    withSingleSplit(),
                    "SELECT key FROM " + table + " ORDER BY key + 1 LIMIT 3",
                    stats -> assertThat(stats.getPhysicalInputPositions()).isEqualTo(ROWS),
                    result -> assertThat(result.getOnlyColumn()).containsExactly(1L, 2L, 3L));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testTopNResultsMatchWithoutDynamicFiltering()
    {
        String table = "test_topn_types_" + randomNameSuffix();
        assertUpdate(
                writeSession(),
                """
                CREATE TABLE %s AS SELECT x AS id,
                    x > 4000 AS flag, CAST(x / 100 AS tinyint) AS tiny, CAST(x AS smallint) AS small, CAST(x AS integer) AS i,
                    CAST(x AS real) AS r, CAST(x AS double) AS d,
                    CAST(x AS decimal(8,2)) AS short_decimal, CAST(x AS decimal(30,2)) AS long_decimal,
                    date_add('day', x, DATE '1960-01-01') AS dt,
                    CAST(date_add('second', x, TIMESTAMP '2020-01-01 00:00:00') AS timestamp(6)) AS ts,
                    CAST(date_add('second', x, TIMESTAMP '2020-01-01 00:00:00 UTC') AS timestamp(6) with time zone) AS tstz,
                    lpad(CAST(x AS varchar), 5, '0') AS str,
                    IF(x % 3 = 0, NULL, x) AS nullable,
                    IF(x % 5 = 0, nan(), CAST(x AS double)) AS with_nan,
                    to_big_endian_64(x) AS bin
                FROM UNNEST(sequence(1, ROWS)) t(x)
                """.replace("%s", table).replace("ROWS", String.valueOf(ROWS)),
                ROWS);
        try {
            List<String> keys = List.of("id", "flag", "tiny", "small", "i", "r", "d", "short_decimal", "long_decimal", "dt", "ts", "tstz", "str", "nullable", "with_nan", "bin");
            for (String key : keys) {
                for (String order : List.of("ASC NULLS FIRST", "ASC NULLS LAST", "DESC NULLS FIRST", "DESC NULLS LAST")) {
                    String sql = "SELECT id, " + key + " AS k FROM " + table + " ORDER BY " + key + " " + order + ", id LIMIT 5";
                    assertThat(rows(computeActual(withSingleSplit(), sql)))
                            .as(sql)
                            .isEqualTo(rows(computeActual(withoutDynamicFiltering(), sql)));
                    // Rows tied on the first sort key are not ordered, compare the keys
                    String single = "SELECT " + key + " AS k FROM " + table + " ORDER BY " + key + " " + order + " LIMIT 5";
                    assertThat(rows(computeActual(withSingleSplit(), single)))
                            .as(single)
                            .isEqualTo(rows(computeActual(withoutDynamicFiltering(), single)));
                }
            }
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testTopNWithNulls()
    {
        String table = "test_topn_nulls_" + randomNameSuffix();
        assertUpdate(
                writeSession(),
                "CREATE TABLE " + table + " AS SELECT IF(x <= 2500 OR x > 6000, NULL, x) AS key, x AS id FROM UNNEST(sequence(1, " + ROWS + ")) t(x)",
                ROWS);
        try {
            assertThat(computeActual(withSingleSplit(), "SELECT key FROM " + table + " ORDER BY key LIMIT 2").getOnlyColumn())
                    .containsExactly(2501L, 2502L);
            assertThat(computeActual(withSingleSplit(), "SELECT key FROM " + table + " ORDER BY key NULLS FIRST, id LIMIT 2").getOnlyColumn())
                    .containsExactly(null, null);
            assertThat(computeActual(withSingleSplit(), "SELECT key FROM " + table + " ORDER BY key DESC NULLS LAST LIMIT 2").getOnlyColumn())
                    .containsExactly(6000L, 5999L);
            assertThat(computeActual(withSingleSplit(), "SELECT key FROM " + table + " ORDER BY key DESC NULLS FIRST, id LIMIT 2").getOnlyColumn())
                    .containsExactly(null, null);
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testTopNWithDeletes()
    {
        String table = createSortedTable("test_topn_deletes", "x AS key");
        try {
            assertUpdate("DELETE FROM " + table + " WHERE key <= 1500", 1500);
            assertUpdate("DELETE FROM " + table + " WHERE key = 7999", 1);
            assertThat(computeActual(withSingleSplit(), "SELECT key FROM " + table + " ORDER BY key LIMIT 3").getOnlyColumn())
                    .containsExactly(1501L, 1502L, 1503L);
            assertThat(computeActual(withSingleSplit(), "SELECT key FROM " + table + " ORDER BY key DESC LIMIT 3").getOnlyColumn())
                    .containsExactly(8000L, 7998L, 7997L);
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testTopNAfterColumnTypeWidening()
    {
        String table = "test_topn_widening_" + randomNameSuffix();
        assertUpdate(writeSession(), "CREATE TABLE " + table + " AS SELECT CAST(x AS integer) AS key FROM UNNEST(sequence(1, " + ROWS + ")) t(x)", ROWS);
        try {
            assertUpdate("ALTER TABLE " + table + " ALTER COLUMN key SET DATA TYPE bigint");
            assertUpdate(writeSession(), "INSERT INTO " + table + " SELECT x + 10000000000 FROM UNNEST(sequence(1, 2000)) t(x)", 2000);
            assertThat(computeActual(withSingleSplit(), "SELECT key FROM " + table + " ORDER BY key DESC LIMIT 2").getOnlyColumn())
                    .containsExactly(10000002000L, 10000001999L);
            assertThat(computeActual(withSingleSplit(), "SELECT key FROM " + table + " ORDER BY key LIMIT 2").getOnlyColumn())
                    .containsExactly(1L, 2L);
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testTopNOnPartitionColumn()
    {
        String table = "test_topn_partitioned_" + randomNameSuffix();
        assertUpdate(
                writeSession(),
                "CREATE TABLE " + table + " WITH (partitioning = ARRAY['part']) AS SELECT x % 4 AS part, x AS key FROM UNNEST(sequence(1, " + ROWS + ")) t(x)",
                ROWS);
        try {
            assertThat(computeActual(withSingleSplit(), "SELECT part, key FROM " + table + " ORDER BY part DESC, key LIMIT 2").getMaterializedRows().stream().map(row -> row.getField(1)).toList())
                    .containsExactly(3L, 7L);
            assertThat(computeActual(withSingleSplit(), "SELECT key FROM " + table + " ORDER BY key LIMIT 2").getOnlyColumn())
                    .containsExactly(1L, 2L);
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + table);
        }
    }

    private static List<String> rows(MaterializedResult result)
    {
        return result.getMaterializedRows().stream()
                .map(row -> Arrays.deepToString(row.getFields().toArray()))
                .toList();
    }

    private String createSortedTable(String prefix, String columns)
    {
        String table = prefix + "_" + randomNameSuffix();
        assertUpdate(
                writeSession(),
                "CREATE TABLE " + table + " AS SELECT " + columns + " FROM UNNEST(sequence(1, " + ROWS + ")) t(x)",
                ROWS);
        return table;
    }

    private Session writeSession()
    {
        return Session.builder(getSession())
                .setCatalogSessionProperty(ICEBERG_CATALOG, "parquet_writer_row_group_max_row_count", String.valueOf(ROW_GROUP_ROWS))
                .build();
    }

    private Session withSingleSplit()
    {
        return Session.builder(getSession())
                .setCatalogSessionProperty(ICEBERG_CATALOG, "max_split_size", "1GB")
                .setSystemProperty("task_concurrency", "1")
                // Emit the rows that pass a filter at once, so the boundary reaches the reader after every page
                .setSystemProperty("filter_and_project_min_output_page_size", "0B")
                .setSystemProperty("filter_and_project_min_output_page_row_count", "1")
                .build();
    }

    private Session withoutDynamicFiltering()
    {
        return Session.builder(getSession())
                .setSystemProperty("enable_dynamic_filtering", "false")
                .build();
    }
}
