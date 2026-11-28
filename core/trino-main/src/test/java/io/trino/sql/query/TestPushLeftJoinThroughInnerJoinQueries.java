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

import static io.trino.SystemSessionProperties.PUSH_LEFT_JOIN_THROUGH_INNER_JOIN;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestPushLeftJoinThroughInnerJoinQueries
{
    private final QueryAssertions assertions;
    private final Session pushed;
    private final Session notPushed;

    public TestPushLeftJoinThroughInnerJoinQueries()
    {
        Session session = testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema(TINY_SCHEMA_NAME)
                .build();
        pushed = Session.builder(session)
                .setSystemProperty(PUSH_LEFT_JOIN_THROUGH_INNER_JOIN, "true")
                .build();
        notPushed = Session.builder(session)
                .setSystemProperty(PUSH_LEFT_JOIN_THROUGH_INNER_JOIN, "false")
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
    public void testCorrelatedScalarSubquery()
    {
        // TPC-H q17
        assertSameResults(
                """
                SELECT sum(l.extendedprice) / 7.0
                FROM lineitem l, part p
                WHERE p.partkey = l.partkey
                    AND p.brand = 'Brand#23'
                    AND p.container = 'MED BOX'
                    AND l.quantity < (SELECT 0.2 * avg(l2.quantity) FROM lineitem l2 WHERE l2.partkey = p.partkey)
                """);

        // TPC-H q02, the subquery is correlated with the first of several joined tables
        assertSameResults(
                """
                SELECT s.acctbal, s.name, n.name, p.partkey, p.mfgr
                FROM part p, supplier s, partsupp ps, nation n, region r
                WHERE p.partkey = ps.partkey
                    AND s.suppkey = ps.suppkey
                    AND p.size = 15
                    AND p.type LIKE '%BRASS'
                    AND s.nationkey = n.nationkey
                    AND n.regionkey = r.regionkey
                    AND r.name = 'EUROPE'
                    AND ps.supplycost = (
                        SELECT min(ps2.supplycost)
                        FROM partsupp ps2, supplier s2, nation n2, region r2
                        WHERE p.partkey = ps2.partkey
                            AND s2.suppkey = ps2.suppkey
                            AND s2.nationkey = n2.nationkey
                            AND n2.regionkey = r2.regionkey
                            AND r2.name = 'EUROPE')
                """);
    }

    @Test
    public void testCorrelatedSubqueryInSemiJoin()
    {
        // TPC-H q20
        assertSameResults(
                """
                SELECT s.name, s.address
                FROM supplier s, nation n
                WHERE s.suppkey IN (
                        SELECT ps.suppkey
                        FROM partsupp ps
                        WHERE ps.partkey IN (SELECT p.partkey FROM part p WHERE p.name LIKE 'forest%')
                            AND ps.availqty > (
                                SELECT 0.5 * sum(l.quantity)
                                FROM lineitem l
                                WHERE l.partkey = ps.partkey
                                    AND l.suppkey = ps.suppkey
                                    AND l.shipdate >= DATE '1994-01-01'
                                    AND l.shipdate < DATE '1995-01-01'))
                    AND s.nationkey = n.nationkey
                    AND n.name = 'CANADA'
                """);
    }

    @Test
    public void testLeftJoinWithUnmatchedRows()
    {
        // Many orders have no matching group, and the left join filter rejects some matches
        assertSameResults(
                """
                SELECT o.orderkey, x.cnt
                FROM orders o
                JOIN customer c ON o.custkey = c.custkey AND c.nationkey = 3
                LEFT JOIN (
                    SELECT custkey, count(*) cnt
                    FROM orders
                    WHERE orderpriority = '1-URGENT'
                    GROUP BY custkey) x
                    ON x.custkey = o.custkey AND x.cnt > o.shippriority + 1
                """);

        // Null keys on the outer side
        assertSameResults(
                """
                SELECT o.orderkey, o.k, x.cnt
                FROM (SELECT orderkey, custkey, nullif(custkey, 370) k FROM orders) o
                JOIN customer c ON o.k = c.custkey AND c.nationkey < 10
                LEFT JOIN (SELECT custkey, count(*) cnt FROM orders GROUP BY custkey) x
                    ON x.custkey = o.k
                """);
    }

    private void assertSameResults(@Language("SQL") String sql)
    {
        MaterializedResult expected = assertions.execute(notPushed, sql);
        MaterializedResult actual = assertions.execute(pushed, sql);
        assertThat(actual.getMaterializedRows()).containsExactlyInAnyOrderElementsOf(expected.getMaterializedRows());
        assertThat(actual.getMaterializedRows()).isNotEmpty();
    }
}
