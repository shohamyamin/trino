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

import io.trino.Session;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static io.trino.SystemSessionProperties.MAX_RECURSION_DEPTH;
import static io.trino.SystemSessionProperties.QUERY_MAX_STAGE_COUNT;
import static io.trino.SystemSessionProperties.getMaxRecursionDepth;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestRecursiveCte
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testSimpleRecursion()
    {
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT n + 2 FROM t WHERE n < 6" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (1), (3), (5), (7)");

        assertThat(assertions.query("WITH RECURSIVE t(n, m) AS (" +
                "          SELECT * FROM (VALUES(1, 2), (4, 100))" +
                "          UNION ALL" +
                "          SELECT n + 1, m - 1 FROM t WHERE n < 5" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (1, 2), (4, 100), (2, 1), (5, 99), (3, 0), (4, -1), (5, -2)");

        assertThat(assertions.query("WITH RECURSIVE t(n, m, o) AS (" +
                "          SELECT * FROM (VALUES(1, 2, ROW(3, 4)), (5, 6, ROW(7, 8)))" +
                "          UNION ALL" +
                "          SELECT t.o.*, ROW(10, 10) FROM t WHERE m < 3" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (1, 2, ROW(3, 4)), (5, 6, ROW(7, 8)), (3, 4, ROW(10, 10))");
    }

    @Test
    public void testUnionDistinct()
    {
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT * FROM (VALUES(1), (1), (10))" +
                "          UNION" +
                "          SELECT n + 2 FROM t WHERE n < 4" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (1), (10), (3), (5)");

        assertThat(assertions.query("WITH RECURSIVE t(n, m) AS (" +
                "          SELECT * FROM (VALUES(1, 2), (2, 3))" +
                "          UNION" +
                "          SELECT n + 1, m + 1 FROM t WHERE n < 3" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (1, 2), (2, 3), (3, 4)");
    }

    @Test
    public void testNestedWith()
    {
        // recursive reference visible in subquery containing WITH
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT * FROM (WITH t2(m) AS (SELECT 4) SELECT m FROM t2 UNION SELECT n + 1 FROM t) t(n) WHERE n < 4" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (1), (2), (3)");

        // recursive reference shadowed by WITH in subquery. The query is effectively not recursive
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT * FROM (WITH t(n) AS (SELECT 5) SELECT n + 1 FROM t)" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (1), (6)");

        // multiple nesting
        assertThat(assertions.query("WITH t(n) AS (" +
                "          WITH t2(m) AS (" +
                "               WITH RECURSIVE t3(p) AS (" +
                "                   SELECT 1" +
                "                   UNION ALL" +
                "                   SELECT * FROM (WITH t4(q) AS (SELECT 4) SELECT p + 1 FROM t3 WHERE p < 3)" +
                "                   )" +
                "               SELECT * from t3" +
                "               )" +
                "           SELECT * FROM t2" +
                "           )" +
                "       SELECT * FROM t"))
                .matches("VALUES (1), (2), (3)");
    }

    @Test
    public void testMultipleWithListEntries()
    {
        // second and third WITH-queries are recursive
        assertThat(assertions.query("WITH RECURSIVE a(x) AS (SELECT 1)," +
                "          b(y) AS (" +
                "               SELECT x FROM a" +
                "               UNION ALL" +
                "               SELECT y + 1 FROM b WHERE y < 2" +
                "               )," +
                "          c(z) AS (" +
                "               SELECT y FROM b" +
                "               UNION ALL" +
                "               SELECT z * 4 FROM c WHERE z < 4" +
                "               )" +
                "          SELECT * FROM a, b, c"))
                .matches("VALUES " +
                        "(1, 1, 1), " +
                        "(1, 1, 2), " +
                        "(1, 1, 4), " +
                        "(1, 1, 8), " +
                        "(1, 2, 1), " +
                        "(1, 2, 2), " +
                        "(1, 2, 4), " +
                        "(1, 2, 8)");
    }

    @Test
    public void testVarchar()
    {
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT CAST(n AS varchar) FROM (VALUES('a'), ('b')) AS T(n)" +
                "          UNION ALL" +
                "          SELECT n || 'x' FROM t WHERE n < 'axx'" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (varchar 'a'), (varchar 'b'), (varchar 'ax'), (varchar 'axx')");
    }

    @Test
    public void testTypeCoercion()
    {
        // integer result of step relation coerced to bigint
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT BIGINT '1'" +
                "          UNION ALL" +
                "          SELECT CAST(n + 1 AS integer) FROM t WHERE n < 3" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (BIGINT '1'), (BIGINT '2'), (BIGINT '3')");

        // result of step relation coerced from decimal(10,0) to decimal(20,10)
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT CAST(1 AS decimal(20,10))" +
                "          UNION ALL" +
                "          SELECT CAST(n + 1 AS decimal(10,0)) FROM t WHERE n < 2" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (CAST(1 AS decimal(20,10))), (CAST(2 AS decimal(20,10)))");

        // result of step relation coerced from varchar(5) to varchar
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT VARCHAR 'ABCDE'" +
                "          UNION ALL" +
                "          SELECT CAST(substr(n, 2) AS varchar(5)) FROM t WHERE n < 'E'" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (VARCHAR 'ABCDE'), (VARCHAR 'BCDE'), (VARCHAR 'CDE'), (VARCHAR 'DE'), (VARCHAR 'E')");

        // multiple coercions
        assertThat(assertions.query("WITH RECURSIVE t(n, m) AS (" +
                "          SELECT BIGINT '1', INTEGER '2'" +
                "          UNION ALL" +
                "          SELECT CAST(n + 1 AS tinyint), CAST(m + 2 AS smallint) FROM t WHERE n < 3" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES " +
                        "(BIGINT '1', INTEGER '2'), " +
                        "(BIGINT '2', INTEGER '4'), " +
                        "(BIGINT '3', INTEGER '6')");
    }

    @Test
    public void testJoin()
    {
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT b + 1 FROM ((SELECT 5) JOIN t ON true) t(a, b)  WHERE b < 3" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (1), (2), (3)");

        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT n + 2 FROM (SELECT 10) u RIGHT JOIN t ON true WHERE n < 6" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES (1), (3), (5), (7)");

        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT n + 2 FROM t LEFT JOIN (SELECT 10) u ON true WHERE n < 6" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES (1), (3), (5), (7)");
    }

    @Test
    public void testCorrelatedSubquery()
    {
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT b + 1 FROM ((SELECT 5) t1(m) JOIN LATERAL (SELECT * FROM t WHERE n * 3 < m) ON true) t(a, b)  WHERE b < 3" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (1), (2)");

        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT * FROM (SELECT * FROM (VALUES 5) t1(m) WHERE 1 IN (SELECT * FROM t WHERE n * 3 < m))" +
                "          )" +
                "          SELECT * from t"))
                .matches("VALUES (1), (5)");
    }

    @Test
    public void testSetOperation()
    {
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          (SELECT n + 2 FROM ((TABLE t) INTERSECT DISTINCT (SELECT 1)) u(n))" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES (1), (3)");

        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          (SELECT n + 2 FROM ((TABLE t) EXCEPT DISTINCT (SELECT 10)) u(n) WHERE n < 3)" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES (1), (3)");
    }

    @Test
    public void testRecursionDepthLimitExceeded()
    {
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT * FROM t" +
                "          )" +
                "          SELECT * FROM t"))
                .failure().hasMessage("Recursion depth limit exceeded (%s). Use 'max_recursion_depth' session property to modify the limit.", getMaxRecursionDepth(assertions.getDefaultSession()));
    }

    @Test
    public void testDuplicateOutputsInAnchorAndStepRelation()
    {
        // This example tests recursive query with symbol ambiguity on different stages of recursion planning:
        // - the base relation outputs the same symbol (`a`) twice, once as `a`, and once as `root_a`
        // - the step relation in the first recursion step also outputs the same symbol twice:
        // `T.orig_a` is the same as `CTE.root_a`, and the planner uses the same output symbol for both.
        // In each case, such ambiguity is resolved by adding a disambiguating projection,
        // so that the output consists of distinct symbols.
        // This is necessary to successfully replace the part of the plan with another plan
        // in the next recursion step. The replacement must fit in the output layout of the previous
        // recursion step, without a constraint that certain outputs should be equal.
        assertThat(assertions.query(
                Session.builder(assertions.getDefaultSession())
                        .setSystemProperty(MAX_RECURSION_DEPTH, "4")
                        .build(),
                "WITH RECURSIVE " +
                        "        T(a, orig_a) AS (VALUES (1, 0), (2, 0), (3, 1), (4, 1), (5, 2), (6, 3), (7, 5)), " +
                        "        CTE(a, orig_a, base_id, root_a) AS( " +
                        "                                           SELECT a, orig_a, 'base_entry', a " +
                        "                                               FROM T " +
                        "                                               WHERE orig_a = 0 " +
                        "                                           UNION ALL " +
                        "                                           SELECT T.a, T.orig_a, 'derived', CTE.root_a " +
                        "                                               FROM T " +
                        "                                               INNER JOIN " +
                        "                                               CTE " +
                        "                                               ON CTE.a = T.orig_a " +
                        "                                           ) " +
                        "SELECT * FROM CTE"))
                .matches("VALUES (1, 0, 'base_entry', 1), " +
                        "        (2, 0, 'base_entry', 2), " +
                        "        (3, 1, 'derived',    1), " +
                        "        (4, 1, 'derived',    1), " +
                        "        (5, 2, 'derived',    2), " +
                        "        (6, 3, 'derived',    1), " +
                        "        (7, 5, 'derived',    2)");
    }

    @Test
    public void testLambda()
    {
        assertThat(assertions.query(
                """
                WITH RECURSIVE t(list) AS (
                    SELECT ARRAY[0]
                    UNION ALL
                    SELECT list || 0
                    FROM t
                    WHERE any_match(list, x -> x = x) AND cardinality(list) < 4)
                SELECT * FROM t
                """))
                .matches("VALUES (ARRAY[0]), (ARRAY[0, 0]), (ARRAY[0, 0, 0]), (ARRAY[0, 0, 0, 0])");

        // lambda contains a symbol other than lambda argument (a)
        assertThat(assertions.query(
                """
                WITH RECURSIVE t(list, a) AS (
                    SELECT ARRAY[0], 1
                    UNION ALL
                    SELECT list || a, a + 1
                    FROM t
                    WHERE all_match(list, x -> x < a) AND cardinality(list) < 4)
                SELECT list FROM t
                """))
                .matches("VALUES (ARRAY[0]), (ARRAY[0, 1]), (ARRAY[0, 1, 2]), (ARRAY[0, 1, 2, 3])");
    }

    @Test
    public void testTableFunctionInRecursiveCte()
    {
        // Zero-source table function as the anchor of a recursive CTE.
        assertThat(assertions.query(
                """
                WITH RECURSIVE t(n) AS (
                    SELECT sequential_number FROM TABLE(system.builtin.sequence(start => 1, stop => 3))
                    UNION ALL
                    SELECT n + 10 FROM t WHERE n < 10)
                SELECT * FROM t
                """))
                .matches("VALUES (BIGINT '1'), (BIGINT '2'), (BIGINT '3'), (BIGINT '11'), (BIGINT '12'), (BIGINT '13')");

        // Immediate termination: recursive step produces no rows
        assertThat(assertions.query(
                """
                WITH RECURSIVE t(n) AS (
                    SELECT sequential_number FROM TABLE(system.builtin.sequence(start => 1, stop => 3))
                    UNION ALL
                    SELECT n FROM t WHERE false)
                SELECT * FROM t
                """))
                .matches("VALUES (BIGINT '1'), (BIGINT '2'), (BIGINT '3')");

        // UNION DISTINCT instead of UNION ALL
        assertThat(assertions.query(
                """
                WITH RECURSIVE t(n) AS (
                    SELECT sequential_number FROM TABLE(system.builtin.sequence(start => 1, stop => 3))
                    UNION
                    SELECT n + 1 FROM t WHERE n < 4)
                SELECT * FROM t
                """))
                .matches("VALUES (BIGINT '1'), (BIGINT '2'), (BIGINT '3'), (BIGINT '4')");
    }

    @Test
    public void testTableFunctionInRecursiveCteDepthExceeded()
    {
        // table function in recursive CTE with recursion depth exceeded
        assertThat(assertions.query(
                """
                WITH RECURSIVE t(n) AS (
                    SELECT sequential_number FROM TABLE(system.builtin.sequence(start => 1, stop => 1))
                    UNION ALL
                    SELECT n + 1 FROM t)
                SELECT * FROM t
                """))
                .failure().hasMessageContaining("Recursion depth limit exceeded");
    }

    @Test
    public void testTableFunctionWithTableArgumentInRecursiveCte()
    {
        // exclude_columns gives the TableFunctionNode a non-empty source list
        assertThat(assertions.query(
                """
                WITH RECURSIVE t(n) AS (
                    SELECT a FROM TABLE(system.builtin.exclude_columns(
                        input => TABLE(VALUES (1, 10), (2, 20)) x(a, b),
                        columns => DESCRIPTOR(b)))
                    UNION ALL
                    SELECT n + 10 FROM t WHERE n < 10)
                SELECT * FROM t
                """))
                .matches("VALUES (1), (2), (11), (12)");
    }

    @Test
    public void testTreeWalk()
    {
        // several paths lead to node 4 and node 5: every path is a row
        assertThat(assertions.query("WITH RECURSIVE " +
                "          e(parent, child) AS (VALUES (1, 2), (1, 3), (2, 4), (3, 4), (4, 5))," +
                "          t(node, depth) AS (" +
                "          SELECT 1, 0" +
                "          UNION ALL" +
                "          SELECT e.child, t.depth + 1 FROM t JOIN e ON e.parent = t.node" +
                "          )" +
                "          SELECT node, depth, count(*) FROM t GROUP BY node, depth"))
                .matches("VALUES (1, 0, BIGINT '1'), (2, 1, BIGINT '1'), (3, 1, BIGINT '1'), (4, 2, BIGINT '2'), (5, 3, BIGINT '2')");

        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT x FROM t CROSS JOIN UNNEST(ARRAY[n + 1, n + 2]) u(x) WHERE x < 5" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 2, 3, 3, 4, 4, 4");
    }

    @Test
    public void testStepNotDistributiveOverUnion()
    {
        // the step reads a union of the previous level and a constant row
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT n + 1 FROM ((TABLE t) UNION ALL (SELECT 10)) u(n) WHERE n < 3" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 2, 3");

        // the step aggregates the previous level
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT BIGINT '1'" +
                "          UNION ALL" +
                "          SELECT sum(n) * 2 FROM t HAVING sum(n) < 10" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES BIGINT '1', 2, 4, 8, 16");
    }

    @Test
    public void testStepWithOperatorsOverWholeInput()
    {
        // LIMIT sees the whole previous level, not the levels before it
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT * FROM (VALUES 1, 10)" +
                "          UNION ALL" +
                "          SELECT n + 1 FROM (SELECT n FROM t ORDER BY n LIMIT 1) WHERE n < 5" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 10, 2, 3, 4, 5");

        // DISTINCT does not remove the rows of other levels
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT * FROM (VALUES 1, 1)" +
                "          UNION ALL" +
                "          SELECT DISTINCT n + 1 FROM t WHERE n < 3" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 1, 2, 3");

        // EXCEPT removes the duplicates of the previous level only
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT * FROM (VALUES 1, 1)" +
                "          UNION ALL" +
                "          SELECT n + 1 FROM ((TABLE t) EXCEPT (SELECT 100)) u(n) WHERE n < 3" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 1, 2, 3");

        // window function over the previous level
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT * FROM (VALUES 1, 10)" +
                "          UNION ALL" +
                "          SELECT n + 1 FROM (SELECT n, row_number() OVER (ORDER BY n) AS rn FROM t) WHERE rn = 1 AND n < 5" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 10, 2, 3, 4, 5");
    }

    @Test
    public void testNonDeterministicStep()
    {
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT n + 1 FROM t WHERE n < 3 AND random() < 2" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 2, 3");

        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT n + 1 FROM t JOIN (SELECT random() < 2 AS b) u ON b WHERE n < 3" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 2, 3");
    }

    @Test
    public void testRecursionDepthBoundary()
    {
        String query = "WITH RECURSIVE t(n) AS (" +
                "          SELECT 1" +
                "          UNION ALL" +
                "          SELECT n + 1 FROM t JOIN (VALUES 1) u(x) ON n >= x WHERE n < 3" +
                "          )" +
                "          SELECT * FROM t";

        // the level after the last one is empty
        Session enough = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(MAX_RECURSION_DEPTH, "2")
                .build();
        assertThat(assertions.query(enough, query))
                .matches("VALUES 1, 2, 3");

        // the level after the last one is not empty
        Session notEnough = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(MAX_RECURSION_DEPTH, "1")
                .build();
        assertThat(assertions.query(notEnough, query))
                .failure().hasMessage("Recursion depth limit exceeded (1). Use 'max_recursion_depth' session property to modify the limit.");

        // same for a step that does not distribute over UNION ALL
        String aggregation = "WITH RECURSIVE t(n) AS (" +
                "          SELECT BIGINT '1'" +
                "          UNION ALL" +
                "          SELECT max(n) + 1 FROM t HAVING max(n) < 3" +
                "          )" +
                "          SELECT * FROM t";
        assertThat(assertions.query(enough, aggregation))
                .matches("VALUES BIGINT '1', 2, 3");
        assertThat(assertions.query(notEnough, aggregation))
                .failure().hasMessage("Recursion depth limit exceeded (1). Use 'max_recursion_depth' session property to modify the limit.");
    }

    @Test
    public void testUnionDistinctWithJoin()
    {
        assertThat(assertions.query("WITH RECURSIVE " +
                "          e(parent, child) AS (VALUES (1, 2), (1, 3), (2, 4), (3, 4))," +
                "          t(node) AS (" +
                "          SELECT 1" +
                "          UNION" +
                "          SELECT e.child FROM t JOIN e ON e.parent = t.node" +
                "          )" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 2, 3, 4");
    }

    @Test
    public void testRowWiseStepsMatchExpansionOfWholeLevels()
    {
        // Each step is row-wise in the recursive reference, so the recursion is expanded linearly.
        // Wrapping the reference in a LIMIT that does not remove any row makes the step process the whole
        // level at once, which gets the quadratic expansion. Both must return the same rows.
        assertSameAsQuadraticExpansion("SELECT r.n + 1 FROM %s r JOIN (VALUES 1, 2, 3, 4) v(x) ON r.n >= v.x WHERE r.n < 5");
        assertSameAsQuadraticExpansion("SELECT coalesce(v.x, r.n) + 1 FROM %s r LEFT JOIN (VALUES 1, 3, 5) v(x) ON r.n = v.x WHERE r.n < 5");
        assertSameAsQuadraticExpansion("SELECT coalesce(v.x, r.n) + 1 FROM (VALUES 1, 3, 5) v(x) RIGHT JOIN %s r ON r.n = v.x WHERE r.n < 5");
        assertSameAsQuadraticExpansion("SELECT r.n + 1 FROM %s r WHERE r.n IN (SELECT x FROM (VALUES 1, 2, 4) v(x)) AND r.n < 5");
        assertSameAsQuadraticExpansion("SELECT r.n + 1 FROM %s r WHERE r.n NOT IN (SELECT x FROM (VALUES 1, 3) v(x)) AND r.n < 5");
        assertSameAsQuadraticExpansion("SELECT r.n + 1 FROM %s r WHERE EXISTS (SELECT 1 FROM (VALUES 1, 2, 2, 3) v(x) WHERE v.x = r.n) AND r.n < 5");
        assertSameAsQuadraticExpansion("SELECT r.n + 1 + CAST((SELECT count(*) FROM (VALUES 1, 2, 2, 3) v(x) WHERE v.x = r.n) AS integer) FROM %s r WHERE r.n < 6");
        assertSameAsQuadraticExpansion("SELECT r.n + u.x FROM %s r CROSS JOIN UNNEST(ARRAY[1, 2]) u(x) WHERE r.n < 5");
        assertSameAsQuadraticExpansion("SELECT r.n + u.x FROM %s r LEFT JOIN UNNEST(IF(mod(r.n, 2) = 0, ARRAY[1, 2], CAST(NULL AS array(integer)))) u(x) ON true WHERE r.n < 5");
        assertSameAsQuadraticExpansion("SELECT r.n + 1 FROM %s r, (SELECT 1 FROM (VALUES 1, 2) v(x) WHERE x < 2) e WHERE r.n < 4");
    }

    @Test
    public void testNonDeterministicStepsKeepExpansionOfWholeLevels()
    {
        // non-deterministic expressions in the path from the step to the recursive reference
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3 AND random() < 2)" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 2, 3");
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1 UNION ALL SELECT n + 1 + CAST(random() * 0 AS integer) FROM t WHERE n < 3)" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 2, 3");

        // non-deterministic expressions in inputs that are combined with the recursive reference
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3 AND EXISTS (SELECT 1 WHERE random() < 2))" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 2, 3");
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT 1 UNION ALL SELECT n + 1 FROM t, UNNEST(ARRAY[random() < 2]) u(b) WHERE n < 3 AND b)" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 2, 3");
    }

    @Test
    public void testStepWithOffsetKeepsExpansionOfWholeLevels()
    {
        assertThat(assertions.query("WITH RECURSIVE t(n) AS (" +
                "          SELECT * FROM (VALUES 1, 10, 20)" +
                "          UNION ALL" +
                "          SELECT n + 1 FROM (SELECT n FROM t ORDER BY n OFFSET 1) WHERE n < 12)" +
                "          SELECT * FROM t"))
                .matches("VALUES 1, 10, 20, 11");
    }

    private void assertSameAsQuadraticExpansion(String stepTemplate)
    {
        String anchor = "SELECT * FROM (VALUES 1, 2, 2, 3) a(n)";
        String linear = "WITH RECURSIVE t(n) AS (" + anchor + " UNION ALL " + stepTemplate.formatted("t") + ") SELECT * FROM t";
        String wholeLevels = "WITH RECURSIVE t(n) AS (" + anchor + " UNION ALL " + stepTemplate.formatted("(SELECT * FROM t LIMIT 1000000)") + ") SELECT * FROM t";
        // the expansion of whole levels has a copy of the step for every pair of levels
        Session session = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(MAX_RECURSION_DEPTH, "6")
                .setSystemProperty(QUERY_MAX_STAGE_COUNT, "1000")
                .build();
        assertThat(assertions.query(session, linear)).matches(session, wholeLevels);
    }
}
