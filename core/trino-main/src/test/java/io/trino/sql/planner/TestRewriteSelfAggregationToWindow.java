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
import io.trino.cost.StatsAndCosts;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.WindowNode;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.SystemSessionProperties.REWRITE_SELF_AGGREGATION_TO_WINDOW;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.planprinter.PlanPrinter.textLogicalPlan;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRewriteSelfAggregationToWindow
        extends BasePlanTest
{
    @Test
    public void testSingleTable()
    {
        // TPC-H q17
        assertRewritten(
                """
                SELECT sum(l.extendedprice) / 7.0
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23' AND p.container = 'MED BOX'
                    AND l.quantity < (SELECT 0.2 * avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey = p.partkey)
                """,
                "lineitem");
    }

    @Test
    public void testSubqueryOnKeyOfOuterTable()
    {
        assertRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23'
                    AND l.quantity >= (SELECT (min(l2.quantity) + max(l2.quantity)) / 2 FROM lineitem l2 WHERE l2.partkey = l.partkey)
                """,
                "lineitem");
    }

    @Test
    public void testSeveralKeysAndDuplicatedOuterRows()
    {
        assertRewritten(
                """
                SELECT l.orderkey, l.extendedprice, (SELECT max(l2.extendedprice) FROM lineitem l2 WHERE l2.partkey = ps.partkey AND l2.suppkey = ps.suppkey)
                FROM lineitem l, partsupp ps
                WHERE ps.partkey = l.partkey AND ps.suppkey = l.suppkey AND ps.availqty < 100
                """,
                "lineitem");

        assertRewritten(
                """
                SELECT l.orderkey
                FROM lineitem l, partsupp ps
                WHERE ps.partkey = l.partkey AND ps.availqty < 300
                    AND l.quantity >= (SELECT avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey = ps.partkey)
                """,
                "lineitem");
    }

    @Test
    public void testJoinedTables()
    {
        // TPC-DS q32
        assertRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, part p, orders o
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23'
                    AND o.orderkey = l.orderkey AND o.orderdate BETWEEN DATE '1995-01-01' AND DATE '1995-04-01'
                    AND l.extendedprice > (
                        SELECT 1.3 * avg(l2.extendedprice)
                        FROM lineitem l2, orders o2
                        WHERE l2.partkey = p.partkey AND o2.orderkey = l2.orderkey AND o2.orderdate BETWEEN DATE '1995-01-01' AND DATE '1995-04-01')
                """,
                "lineitem",
                "orders");

        // TPC-H q02
        assertRewritten(
                """
                SELECT s.name, p.partkey
                FROM part p, supplier s, partsupp ps, nation n, region r
                WHERE p.partkey = ps.partkey AND s.suppkey = ps.suppkey AND p.size = 15 AND p.type LIKE '%BRASS'
                    AND s.nationkey = n.nationkey AND n.regionkey = r.regionkey AND r.name = 'EUROPE'
                    AND ps.supplycost = (
                        SELECT min(ps2.supplycost)
                        FROM partsupp ps2, supplier s2, nation n2, region r2
                        WHERE p.partkey = ps2.partkey AND s2.suppkey = ps2.suppkey AND s2.nationkey = n2.nationkey
                            AND n2.regionkey = r2.regionkey AND r2.name = 'EUROPE')
                """,
                "partsupp",
                "supplier",
                "nation",
                "region");
    }

    @Test
    public void testIntegerCorrelationKeyOfJoinedTable()
    {
        // the key is a column of the extra table, like the floating point key of testNotRewritten
        assertRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, supplier s
                WHERE s.suppkey = 1 AND s.nationkey = l.suppkey
                    AND l.quantity < (SELECT avg(l2.quantity) FROM lineitem l2 WHERE l2.suppkey = s.nationkey)
                """,
                "lineitem");
    }

    @Test
    public void testNotRewritten()
    {
        // the outer table has an additional predicate
        assertNotRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23' AND l.shipmode = 'AIR'
                    AND l.quantity < (SELECT avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey = p.partkey)
                """);

        // the subquery has an additional predicate
        assertNotRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23'
                    AND l.quantity < (SELECT avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey = p.partkey AND l2.shipmode = 'AIR')
                """);

        // a table is joined to a column that is not the correlation key
        assertNotRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, part p, orders o
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23' AND o.orderkey = l.orderkey AND o.orderstatus = 'F'
                    AND l.quantity < (SELECT avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey = p.partkey)
                """);

        // functions that depend on the number of rows
        assertNotRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23'
                    AND l.quantity < (SELECT 0.2 * sum(l2.quantity) FROM lineitem l2 WHERE l2.partkey = p.partkey)
                """);

        // the outer block does not restrict the rows of the table
        assertNotRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l
                WHERE l.quantity < (SELECT avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey = l.partkey)
                """);

        // min(x, n) and max(x, n) return the n smallest and largest values, which include repeated values
        assertNotRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23'
                    AND l.quantity < (SELECT element_at(max(l2.quantity, 2), 2) FROM lineitem l2 WHERE l2.partkey = p.partkey)
                """);

        // distinct and filtered aggregates
        assertNotRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23'
                    AND l.quantity < (SELECT avg(DISTINCT l2.quantity) FROM lineitem l2 WHERE l2.partkey = p.partkey)
                """);
        assertNotRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23'
                    AND l.quantity < (SELECT avg(l2.quantity) FILTER (WHERE l2.discount > 0.05) FROM lineitem l2 WHERE l2.partkey = p.partkey)
                """);

        // floating point keys are grouped differently by a window than they are matched by a join (NaN, negative zero)
        assertNotRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, supplier s
                WHERE s.suppkey = 1 AND s.acctbal = l.discount
                    AND l.quantity < (SELECT avg(l2.quantity) FROM lineitem l2 WHERE l2.discount = s.acctbal)
                """);

        // the subquery has a non-deterministic predicate, so it reads other rows than the outer block
        assertNotRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23'
                    AND l.quantity < (SELECT avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey = p.partkey AND l2.discount < random())
                """);

        // the outer block joins the table with an outer join
        assertNotRewritten(
                """
                SELECT count(*)
                FROM part p LEFT JOIN lineitem l ON p.partkey = l.partkey
                WHERE p.brand = 'Brand#23'
                    AND p.size < (SELECT avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey = p.partkey)
                """);

        // the correlation is not an equality
        assertNotRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23'
                    AND l.quantity < (SELECT avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey <= p.partkey)
                """);

        // another table
        assertNotRewritten(
                """
                SELECT sum(l.extendedprice)
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23'
                    AND l.quantity < (SELECT avg(ps.availqty) FROM partsupp ps WHERE ps.partkey = p.partkey)
                """);
    }

    private void assertRewritten(@Language("SQL") String sql, String... rewrittenTables)
    {
        PlanAndText rewritten = plan(sql, true);
        PlanAndText original = plan(sql, false);
        assertThat(windows(original)).isEmpty();
        assertThat(windows(rewritten)).as(rewritten.text()).hasSize(1);
        assertThat(scans(rewritten)).isEqualTo(scans(original) - rewrittenTables.length);
    }

    private void assertNotRewritten(@Language("SQL") String sql)
    {
        PlanAndText plan = plan(sql, true);
        assertThat(windows(plan)).as(plan.text()).isEmpty();
    }

    private static List<PlanNode> windows(PlanAndText plan)
    {
        return PlanNodeSearcher.searchFrom(plan.plan().getRoot()).whereIsInstanceOfAny(WindowNode.class).findAll();
    }

    private static int scans(PlanAndText plan)
    {
        return PlanNodeSearcher.searchFrom(plan.plan().getRoot()).whereIsInstanceOfAny(TableScanNode.class).findAll().size();
    }

    private PlanAndText plan(@Language("SQL") String sql, boolean rewrite)
    {
        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(REWRITE_SELF_AGGREGATION_TO_WINDOW, Boolean.toString(rewrite))
                .build();
        PlannerContext plannerContext = getPlanTester().getPlannerContext();
        return getPlanTester().inTransaction(session, transactionSession -> {
            Plan plan = getPlanTester().createPlan(transactionSession, sql, getPlanTester().getPlanOptimizers(false), OPTIMIZED_AND_VALIDATED, NOOP, createPlanOptimizersStatsCollector());
            return new PlanAndText(plan, textLogicalPlan(plan.getRoot(), plannerContext.getMetadata(), plannerContext.getFunctionManager(), StatsAndCosts.empty(), transactionSession, 0, false));
        });
    }

    private record PlanAndText(Plan plan, String text) {}
}
