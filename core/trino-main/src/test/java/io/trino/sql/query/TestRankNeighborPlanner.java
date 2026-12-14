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
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.security.ViewExpression;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.Arrays;
import java.util.List;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.TransactionBuilder.transaction;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestRankNeighborPlanner
{
    private static final String QUERY =
            """
            WITH grouped AS (
                SELECT area, team, yr, period, sum(amount) AS total,
                       avg(sum(amount)) OVER (PARTITION BY area, team, yr) AS mean,
                       rank() OVER (PARTITION BY area, team ORDER BY yr, period) AS position
                FROM measurements, regions
                WHERE area_id = id
                  AND (yr = 2040 OR (yr = 2040 - 1 AND period = 12) OR (yr = 2040 + 1 AND period = 1))
                GROUP BY area, team, yr, period
            ), neighbors AS (
                SELECT grouped.area, grouped.team, grouped.yr, grouped.period,
                       grouped.mean, grouped.total, earlier.total AS before_total, later.total AS after_total
                FROM grouped, grouped earlier, grouped later
                WHERE grouped.area = earlier.area AND grouped.area = later.area
                  AND grouped.team = earlier.team AND grouped.team = later.team
                  AND grouped.position = earlier.position + 1 AND grouped.position = later.position - 1
            )
            SELECT * FROM neighbors WHERE yr = 2040
            """;

    private final QueryAssertions assertions;

    public TestRankNeighborPlanner()
    {
        QueryRunner runner = new StandaloneQueryRunner(testSessionBuilder().setCatalog("lake").setSchema("example").build());
        for (String connector : ImmutableList.of("iceberg", "mock")) {
            runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withName(connector)
                    .withGetColumns(table -> switch (table.getTableName()) {
                        case "regions" -> ImmutableList.of(new ColumnMetadata("id", BIGINT), new ColumnMetadata("area", VARCHAR));
                        case "departments" -> ImmutableList.of(new ColumnMetadata("code", VARCHAR), new ColumnMetadata("department", VARCHAR));
                        case "offices" -> ImmutableList.of(new ColumnMetadata("office_id", BIGINT), new ColumnMetadata("office", VARCHAR));
                        default -> ImmutableList.of(
                                new ColumnMetadata("area_id", BIGINT),
                                new ColumnMetadata("team", VARCHAR),
                                new ColumnMetadata("yr", BIGINT),
                                new ColumnMetadata("period", INTEGER),
                                new ColumnMetadata("amount", createDecimalType(9, 2)));
                    })
                    .withData(table -> switch (table.getTableName()) {
                        case "regions" -> ImmutableList.of(ImmutableList.of(1L, "west"), Arrays.asList(2L, null));
                        case "departments" -> ImmutableList.of(ImmutableList.of("a", "finance"), ImmutableList.of("b", "ops"));
                        case "offices" -> ImmutableList.of(ImmutableList.of(1L, "north"), ImmutableList.of(2L, "south"));
                        default -> ImmutableList.of(
                                ImmutableList.of(1L, "a", 2039L, 12, 2000L),
                                ImmutableList.of(1L, "a", 2040L, 1, 200L),
                                ImmutableList.of(1L, "a", 2040L, 1, 300L),
                                Arrays.asList(1L, "a", 2040L, 3, null),
                                ImmutableList.of(1L, "a", 2040L, 4, 900L),
                                Arrays.asList(1L, "a", 2040L, null, 1000L),
                                ImmutableList.of(1L, "a", 2041L, 1, 3000L),
                                ImmutableList.of(1L, "b", 2040L, 1, 100L),
                                ImmutableList.of(1L, "b", 2040L, 2, 200L),
                                ImmutableList.of(2L, "a", 2040L, 1, 100L),
                                ImmutableList.of(2L, "a", 2040L, 2, 200L),
                                ImmutableList.of(2L, "a", 2040L, 3, 300L),
                                Arrays.asList(1L, null, 2040L, 1, 100L),
                                Arrays.asList(1L, null, 2040L, 2, 200L),
                                Arrays.asList(1L, null, 2040L, 3, 300L));
                    })
                    .withRowFilter(table -> table.getTableName().equals("filtered") ? ViewExpression.builder().expression("area_id > 0").build() : null)
                    .withColumnMask((table, column) -> table.getTableName().equals("masked") && column.equals("amount") ? ViewExpression.builder().expression("amount").build() : null)
                    .build()));
        }
        runner.createCatalog("lake", "iceberg", ImmutableMap.of());
        runner.createCatalog("iceberg", "mock", ImmutableMap.of());
        assertions = new QueryAssertions(runner);
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testAdjacentGroups()
    {
        assertThat(windowFunctions(QUERY, 2)).containsExactlyInAnyOrder("lag", "lag", "lead", "lead", "avg");
        assertThat(assertions.query(QUERY))
                .matches(QUERY.replace("measurements", "iceberg.example.measurements"))
                .matches(
                        """
                        SELECT CAST('west' AS varchar), CAST('a' AS varchar), BIGINT '2040', period,
                               CAST(8 AS decimal(38, 2)), CAST(total AS decimal(38, 2)),
                               CAST(before_total AS decimal(38, 2)), CAST(after_total AS decimal(38, 2))
                        FROM (VALUES (1, 5, 20, NULL), (3, NULL, 5, 9), (4, 9, NULL, 10), (NULL, 10, 9, 30))
                            AS expected(period, total, before_total, after_total)
                        """);
    }

    @Test
    public void testOuterFiltersAndLimit()
    {
        String query = QUERY
                .replace("FROM measurements, regions", "FROM departments, measurements, regions, offices")
                .replace("WHERE area_id = id", "WHERE area_id = id AND team = code AND area_id = office_id")
                .replace("area, team", "area, team, department, office")
                .replace("grouped.team,", "grouped.team, grouped.department, grouped.office,")
                .replace("WHERE grouped.area",
                        """
                        WHERE grouped.department = earlier.department AND grouped.department = later.department
                          AND grouped.office = earlier.office AND grouped.office = later.office
                          AND grouped.area""") +
                """
                AND mean > 0 AND CASE WHEN mean > 0 THEN abs(total - mean) / mean END > DECIMAL '0.2'
                ORDER BY total - mean, 3 LIMIT 4
                """;
        assertThat(windowFunctions(query, 4)).contains("lag", "lead", "avg");
        assertThat(assertions.query(query)).matches(query.replace("measurements", "iceberg.example.measurements"));
    }

    @Test
    public void testUnprovenNeighbors()
    {
        for (String query : ImmutableList.of(
                QUERY.replace("ORDER BY yr, period", "ORDER BY yr"),
                QUERY.replace("yr, period, sum", "yr, sum").replace("grouped.yr, grouped.period,", "grouped.yr,"),
                QUERY.replace("GROUP BY area, team, yr, period", "GROUP BY GROUPING SETS ((area, team, yr, period))"),
                QUERY.replace("rank()", "dense_rank()"),
                QUERY.replace("AND grouped.team = later.team", ""),
                QUERY.replace("earlier.position + 1", "earlier.position + 2"),
                QUERY.replace("later.position - 1", "later.position + 1"),
                QUERY.replace("later.position - 1", "later.position - 1 AND grouped.yr = earlier.yr"),
                QUERY.replace("grouped later", "(SELECT * FROM grouped) later"),
                QUERY.replace("grouped later", "other_group later").replace("), neighbors", "), other_group AS (SELECT * FROM grouped), neighbors"))) {
            assertThat(windowFunctions(query, 6)).doesNotContain("lag", "lead");
        }
    }

    @Test
    public void testUnsafeInputs()
    {
        for (String query : ImmutableList.of(
                QUERY.replace("measurements", "iceberg.example.measurements"),
                QUERY.replace("measurements", "masked"),
                QUERY.replace("measurements", "filtered"),
                QUERY.replace("measurements", "\"measurements$partitions\""),
                QUERY.replace("measurements", "measurements TABLESAMPLE BERNOULLI (50)"),
                QUERY.replace("sum(amount)", "sum(CAST(amount AS double))"),
                QUERY.replace("sum(amount)", "sum(amount + 1)"),
                QUERY.replace("area_id = id", "area_id = id AND random() > 0.3"),
                QUERY.replace("area_id = id", "area_id = id AND 1 / period > 0"))) {
            assertThat(windowFunctions(query, 6)).doesNotContain("lag", "lead");
        }
    }

    private List<String> windowFunctions(String query, int scans)
    {
        QueryRunner runner = assertions.getQueryRunner();
        PlanNode plan = transaction(runner.getTransactionManager(), runner.getPlannerContext().getMetadata(), runner.getAccessControl())
                .execute(runner.getDefaultSession(), session -> {
                    return runner.createPlan(session, query).getRoot();
                });
        assertThat(searchFrom(plan).whereIsInstanceOfAny(TableScanNode.class).count()).as(query).isEqualTo(scans);
        return searchFrom(plan).whereIsInstanceOfAny(WindowNode.class).findAll().stream()
                .map(WindowNode.class::cast)
                .flatMap(window -> window.getWindowFunctions().values().stream())
                .map(function -> function.getResolvedFunction().name().functionName())
                .toList();
    }
}
