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
package io.trino.sql.planner;

import io.trino.plugin.iceberg.IcebergQueryRunner;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import jdk.jfr.consumer.RecordedMethod;
import jdk.jfr.consumer.RecordingStream;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.AggregationNode.Step.INTERMEDIATE;
import static org.assertj.core.api.Assertions.assertThat;

final class TestIcebergGroupedJoin
{
    @Test
    void testBuildLabels()
            throws Exception
    {
        // DistributedQueryRunner overrides the production default with PARTITIONED.
        try (DistributedQueryRunner runner = IcebergQueryRunner.builder()
                .addCoordinatorProperty("join-distribution-type", "AUTOMATIC")
                .build()) {
            runner.execute("""
                    CREATE TABLE sales AS
                    SELECT CAST(p AS integer) AS product_id, CAST(s AS integer) AS store_id,
                           CAST(IF(p % 16 = 0, NULL, n * DECIMAL '1.25') AS decimal(10, 2)) AS amount
                    FROM UNNEST(sequence(1, 256)) AS products(p)
                    CROSS JOIN UNNEST(sequence(1, 256)) AS stores(s)
                    CROSS JOIN (VALUES 1, 2) AS amounts(n)
                    UNION ALL VALUES (NULL, 1, 100.00), (1, NULL, 200.00)
                    """);
            runner.execute("""
                    CREATE TABLE products AS
                    SELECT id, CAST(NULLIF(id % 16, 0) AS varchar) AS category, id % 4 AS department
                    FROM (SELECT CAST(IF(i = 257, 1, i) AS integer) AS id FROM UNNEST(sequence(1, 257)) AS t(i))
                    """);
            runner.execute("""
                    CREATE TABLE stores AS
                    SELECT id, NULLIF(id % 16, 0) AS region, id % 4 AS district
                    FROM (SELECT CAST(IF(i = 257, 1, i) AS integer) AS id FROM UNNEST(sequence(1, 257)) AS t(i))
                    """);
            String sql = """
                    SELECT category, department, region, district, sum(amount)
                    FROM sales
                    JOIN products ON product_id = products.id
                    JOIN stores ON store_id = stores.id
                    GROUP BY category, department, region, district
                    """;
            // Trace dictionary reads and actual tuple processing, not just planner eligibility.
            Set<String> expectedMethods = Set.of(
                    "io.trino.operator.join.nonspilling.BuildDictionary::values",
                    "io.trino.operator.FlatGroupByHash$GetTupleDictionaryGroupIdsWork::process");
            MaterializedResultWithPlan actual;
            Set<String> methods = new HashSet<>();
            try (RecordingStream recording = new RecordingStream()) {
                recording.enable("jdk.MethodTrace").withoutThreshold().withoutStackTrace().with("filter", String.join(";", expectedMethods));
                recording.onEvent("jdk.MethodTrace", event -> {
                    RecordedMethod method = event.getValue("method");
                    methods.add(method.getType().getName() + "::" + method.getName());
                });
                recording.startAsync();
                actual = runner.executeWithPlan(runner.getDefaultSession(), sql);
                recording.stop();
            }

            // Each dimension has two rows for key 1; compute their multiplicity without joins.
            MaterializedResult expected = runner.execute("""
                    SELECT CAST(NULLIF(product_id % 16, 0) AS varchar), product_id % 4,
                           NULLIF(store_id % 16, 0), store_id % 4,
                           sum(amount * IF(product_id = 1, 2, 1) * IF(store_id = 1, 2, 1))
                    FROM sales
                    WHERE product_id IS NOT NULL AND store_id IS NOT NULL
                    GROUP BY 1, 2, 3, 4
                    """);
            assertThat(actual.result().getTypes()).isEqualTo(expected.getTypes());
            assertThat(actual.result().getMaterializedRows()).containsExactlyInAnyOrderElementsOf(expected.getMaterializedRows());
            assertThat(searchFrom(actual.queryPlan().orElseThrow().getRoot())
                    .where(node -> node instanceof AggregationNode aggregation && aggregation.getStep() == INTERMEDIATE)
                    .findAll())
                    .singleElement()
                    .satisfies(node -> assertThat(GroupedJoin.findBuildLabelJoins((AggregationNode) node)).hasSize(2));
            assertThat(methods).containsAll(expectedMethods);
        }
    }
}
