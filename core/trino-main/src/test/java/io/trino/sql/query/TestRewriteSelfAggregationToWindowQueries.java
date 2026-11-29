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

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static io.trino.SystemSessionProperties.REWRITE_SELF_AGGREGATION_TO_WINDOW;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestRewriteSelfAggregationToWindowQueries
{
    private final QueryAssertions assertions;
    private final Session rewritten;
    private final Session original;

    public TestRewriteSelfAggregationToWindowQueries()
    {
        Session session = testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema(TINY_SCHEMA_NAME)
                .build();
        rewritten = Session.builder(session)
                .setSystemProperty(REWRITE_SELF_AGGREGATION_TO_WINDOW, "true")
                .build();
        original = Session.builder(session)
                .setSystemProperty(REWRITE_SELF_AGGREGATION_TO_WINDOW, "false")
                .build();
        QueryRunner runner = new StandaloneQueryRunner(session);
        runner.installPlugin(new TpchPlugin());
        runner.createCatalog(TEST_CATALOG_NAME, "tpch", ImmutableMap.of("tpch.splits-per-node", "4"));
        assertions = new QueryAssertions(runner);
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testSingleTable()
    {
        assertSameResults(
                """
                SELECT round(sum(l.extendedprice) / 7.0, 2)
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23' AND p.container = 'MED BOX'
                    AND l.quantity < (SELECT 0.2 * avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey = p.partkey)
                """);

        // all rows, not only the aggregate
        assertSameResults(
                """
                SELECT l.orderkey, l.linenumber, l.quantity, round((SELECT 0.2 * avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey = p.partkey), 6)
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.size = 1 AND p.partkey < 500
                """);

        assertSameResults(
                """
                SELECT l.orderkey, l.linenumber
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.size < 3
                    AND l.quantity >= (SELECT (min(l2.quantity) + max(l2.quantity)) / 2 FROM lineitem l2 WHERE l2.partkey = l.partkey)
                    AND l.discount <= (SELECT avg(l3.discount) FROM lineitem l3 WHERE l3.partkey = l.partkey)
                """);
    }

    @Test
    public void testSeveralKeys()
    {
        assertSameResults(
                """
                SELECT l.orderkey, l.linenumber, l.extendedprice, (SELECT max(l2.extendedprice) FROM lineitem l2 WHERE l2.partkey = ps.partkey AND l2.suppkey = ps.suppkey)
                FROM lineitem l, partsupp ps
                WHERE ps.partkey = l.partkey AND ps.suppkey = l.suppkey AND ps.availqty < 100
                """);
    }

    @Test
    public void testJoinedTables()
    {
        assertSameResults(
                """
                SELECT round(sum(l.extendedprice), 2)
                FROM lineitem l, part p, orders o
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23'
                    AND o.orderkey = l.orderkey AND o.orderdate BETWEEN DATE '1995-01-01' AND DATE '1995-04-01'
                    AND l.extendedprice > (
                        SELECT 1.3 * avg(l2.extendedprice)
                        FROM lineitem l2, orders o2
                        WHERE l2.partkey = p.partkey AND o2.orderkey = l2.orderkey AND o2.orderdate BETWEEN DATE '1995-01-01' AND DATE '1995-04-01')
                """);

        assertSameResults(
                """
                SELECT s.name, s.acctbal, n.name, p.partkey
                FROM part p, supplier s, partsupp ps, nation n, region r
                WHERE p.partkey = ps.partkey AND s.suppkey = ps.suppkey AND p.size = 15 AND p.type LIKE '%BRASS'
                    AND s.nationkey = n.nationkey AND n.regionkey = r.regionkey AND r.name = 'EUROPE'
                    AND ps.supplycost = (
                        SELECT min(ps2.supplycost)
                        FROM partsupp ps2, supplier s2, nation n2, region r2
                        WHERE p.partkey = ps2.partkey AND s2.suppkey = ps2.suppkey AND s2.nationkey = n2.nationkey
                            AND n2.regionkey = r2.regionkey AND r2.name = 'EUROPE')
                """);
    }

    @Test
    public void testDuplicatedOuterRows()
    {
        // every row of the outer table is repeated by the matches of the extra table, which does not change min, max and avg
        assertSameResults(
                """
                SELECT l.orderkey, l.linenumber, l.quantity
                FROM lineitem l, partsupp ps
                WHERE ps.partkey = l.partkey AND ps.availqty < 300
                    AND l.quantity >= (SELECT avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey = ps.partkey)
                """);
    }

    @Test
    public void testKeyOfExtraTable()
    {
        assertSameResults(
                """
                SELECT l.orderkey, l.linenumber, l.quantity
                FROM lineitem l, supplier s
                WHERE s.nationkey < 3 AND s.nationkey = l.suppkey
                    AND l.quantity >= (SELECT avg(l2.quantity) FROM lineitem l2 WHERE l2.suppkey = s.nationkey)
                """);
    }

    @Test
    public void testNotRewritten()
    {
        assertSameResults(
                """
                SELECT round(sum(l.extendedprice), 2)
                FROM lineitem l, part p, orders o
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23' AND o.orderkey = l.orderkey AND o.orderstatus = 'F'
                    AND l.quantity < (SELECT avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey = p.partkey)
                """);

        assertSameResults(
                """
                SELECT round(sum(l.extendedprice), 2)
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey AND p.brand = 'Brand#23'
                    AND l.quantity < (SELECT 0.2 * sum(l2.quantity) FROM lineitem l2 WHERE l2.partkey = p.partkey)
                """);
    }

    private void assertSameResults(@Language("SQL") String sql)
    {
        MaterializedResult expected = assertions.execute(original, sql);
        MaterializedResult actual = assertions.execute(rewritten, sql);
        assertThat(expected.getRowCount()).isGreaterThan(0);
        assertThat(actual.getMaterializedRows()).containsExactlyInAnyOrderElementsOf(expected.getMaterializedRows());
    }
}
