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

import io.trino.Session;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.TableScanNode;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import static io.trino.SystemSessionProperties.MERGE_CROSS_JOINED_GLOBAL_AGGREGATIONS;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static org.assertj.core.api.Assertions.assertThat;

public class TestMergeCrossJoinedGlobalAggregations
        extends BasePlanTest
{
    @Test
    public void testMergeScalarSubqueries()
    {
        assertTableScans(
                """
                SELECT
                    (SELECT count(*) FROM orders WHERE orderstatus = 'F'),
                    (SELECT sum(totalprice) FROM orders WHERE orderstatus = 'O'),
                    (SELECT avg(totalprice) FROM orders)
                """,
                1,
                3);

        // scalar subqueries over another table are not merged with them
        assertTableScans(
                """
                SELECT
                    (SELECT count(*) FROM orders WHERE orderstatus = 'F'),
                    (SELECT max(name) FROM nation),
                    (SELECT sum(totalprice) FROM orders WHERE orderstatus = 'O')
                """,
                2,
                3);

        // subqueries cross joined with another relation
        assertTableScans(
                """
                SELECT name, CASE WHEN (SELECT count(*) FROM orders WHERE totalprice > 1000) > 10 THEN (SELECT avg(totalprice) FROM orders WHERE orderpriority = '1-URGENT') END
                FROM nation
                WHERE regionkey = 1
                """,
                2,
                3);
    }

    @Test
    public void testMergeSubqueriesOverJoins()
    {
        // joins of the same tables that differ in the filter of one table
        assertTableScans(
                """
                SELECT
                    (SELECT count(*) FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey JOIN customer c ON o.custkey = c.custkey
                        WHERE c.mktsegment = 'BUILDING' AND o.orderdate < DATE '1994-01-01'),
                    (SELECT count(*) FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey JOIN customer c ON o.custkey = c.custkey
                        WHERE c.mktsegment = 'BUILDING' AND o.orderdate >= DATE '1994-01-01' AND o.orderdate < DATE '1996-01-01'),
                    (SELECT sum(l.extendedprice) FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey JOIN customer c ON o.custkey = c.custkey
                        WHERE c.mktsegment = 'BUILDING' AND o.orderdate >= DATE '1996-01-01')
                """,
                3,
                9);

        // the first and third subquery differ in the filter of the orders scan, the second joins another table
        assertTableScans(
                """
                SELECT
                    (SELECT count(*) FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey WHERE o.orderdate < DATE '1994-01-01'),
                    (SELECT count(*) FROM lineitem l JOIN supplier s ON l.suppkey = s.suppkey WHERE s.nationkey = 3),
                    (SELECT count(*) FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey WHERE o.orderdate >= DATE '1996-01-01')
                """,
                4,
                6);
    }

    @Test
    public void testDoesNotMergeJoinsWithDifferentFiltersOnSeveralTables()
    {
        // merging would produce the rows of the cross product of the filters of both tables
        assertTableScans(
                """
                SELECT
                    (SELECT count(*) FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey WHERE o.orderdate < DATE '1994-01-01' AND l.quantity < 10),
                    (SELECT count(*) FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey WHERE o.orderdate >= DATE '1994-01-01' AND l.quantity >= 10)
                """,
                4,
                4);

        // different join keys
        assertTableScans(
                """
                SELECT
                    (SELECT count(*) FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey WHERE o.orderdate < DATE '1994-01-01'),
                    (SELECT count(*) FROM lineitem l JOIN orders o ON l.suppkey = o.custkey WHERE o.orderdate >= DATE '1994-01-01')
                """,
                4,
                4);
    }

    @Test
    public void testDoesNotMergeOtherSources()
    {
        // a non-deterministic filter would be evaluated once for the rows of both subqueries
        assertTableScans(
                """
                SELECT
                    (SELECT count(*) FROM orders WHERE orderstatus = 'F' AND totalprice > random() * 1000),
                    (SELECT count(*) FROM orders WHERE orderstatus = 'O' AND totalprice > random() * 1000)
                """,
                2,
                2);

        // aggregations that already have a filter
        assertTableScans(
                """
                SELECT
                    (SELECT count(*) FILTER (WHERE totalprice > 1000) FROM orders WHERE orderstatus = 'F'),
                    (SELECT count(*) FILTER (WHERE totalprice > 1000) FROM orders WHERE orderstatus = 'O')
                """,
                2,
                2);

        // outer joins do not take part in the merge
        assertTableScans(
                """
                SELECT
                    (SELECT count(*) FROM orders o LEFT JOIN customer c ON o.custkey = c.custkey WHERE o.orderstatus = 'F'),
                    (SELECT count(*) FROM orders o LEFT JOIN customer c ON o.custkey = c.custkey WHERE o.orderstatus = 'O')
                """,
                4,
                4);
    }

    @Test
    public void testDoesNotMergeGroupedAggregations()
    {
        assertTableScans(
                """
                SELECT *
                FROM (SELECT orderstatus, count(*) FROM orders GROUP BY orderstatus)
                CROSS JOIN (SELECT sum(totalprice) FROM orders)
                """,
                2,
                2);
    }

    private void assertTableScans(@Language("SQL") String sql, int merged, int notMerged)
    {
        assertThat(countTableScans(sql, true)).isEqualTo(merged);
        assertThat(countTableScans(sql, false)).isEqualTo(notMerged);
    }

    private int countTableScans(@Language("SQL") String sql, boolean merge)
    {
        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(MERGE_CROSS_JOINED_GLOBAL_AGGREGATIONS, Boolean.toString(merge))
                .build();
        Plan plan = getPlanTester().inTransaction(session, transactionSession ->
                getPlanTester().createPlan(transactionSession, sql, getPlanTester().getPlanOptimizers(false), OPTIMIZED_AND_VALIDATED, NOOP, createPlanOptimizersStatsCollector()));
        return PlanNodeSearcher.searchFrom(plan.getRoot())
                .whereIsInstanceOfAny(TableScanNode.class)
                .findAll()
                .size();
    }
}
