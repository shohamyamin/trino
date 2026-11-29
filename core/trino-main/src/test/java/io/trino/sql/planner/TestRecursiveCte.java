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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.function.OperatorType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.assertions.PlanMatchPattern;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.LogicalPlanner.Stage.CREATED;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.expression;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.union;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.assertions.PlanMatchPattern.window;
import static io.trino.sql.planner.assertions.PlanMatchPattern.windowFunction;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRecursiveCte
        extends BasePlanTest
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction FAIL = FUNCTIONS.resolveFunction("fail", fromTypes(INTEGER, VARCHAR));
    private static final ResolvedFunction ADD_INTEGER = FUNCTIONS.resolveOperator(OperatorType.ADD, ImmutableList.of(INTEGER, INTEGER));

    @Override
    protected PlanTester createPlanTester()
    {
        Session.SessionBuilder sessionBuilder = testSessionBuilder()
                .setSystemProperty("max_recursion_depth", "1");

        return PlanTester.create(sessionBuilder.build());
    }

    @Test
    public void testRecursiveQuery()
    {
        @Language("SQL") String sql = "WITH RECURSIVE t(n) AS (" +
                "                SELECT 1" +
                "                UNION ALL" +
                "                SELECT n + 2 FROM t WHERE n < 6" +
                "                )" +
                "                SELECT * from t";

        PlanMatchPattern pattern =
                anyTree(
                        union(
                                // base term
                                project(project(project(
                                        ImmutableMap.of("expr", expression(new Constant(INTEGER, 1L))),
                                        values()))),
                                // first recursion step
                                project(project(project(
                                        ImmutableMap.of("expr_0", expression(new Call(ADD_INTEGER, ImmutableList.of(new Reference(INTEGER, "expr"), new Constant(INTEGER, 2L))))),
                                        filter(
                                                comparison(LESS_THAN, new Reference(INTEGER, "expr"), new Constant(INTEGER, 6L)),
                                                project(project(project(project(
                                                        ImmutableMap.of("expr", expression(new Constant(INTEGER, 1L))),
                                                        values())))))))),
                                // "post-recursion" step with convergence assertion
                                filter(
                                        ifExpression(
                                                comparison(GREATER_THAN_OR_EQUAL, new Reference(BIGINT, "count"), new Constant(BIGINT, 0L)),
                                                new Cast(new Call(FAIL, ImmutableList.of(new Constant(INTEGER, (long) NOT_SUPPORTED.toErrorCode().getCode()), new Constant(VARCHAR, Slices.utf8Slice("Recursion depth limit exceeded (1). Use 'max_recursion_depth' session property to modify the limit.")))), BOOLEAN),
                                                TRUE),
                                        window(windowBuilder -> windowBuilder
                                                        .addFunction(
                                                                "count",
                                                                windowFunction("count", ImmutableList.of(), DEFAULT_FRAME)),
                                                project(project(project(
                                                        ImmutableMap.of("expr_1", expression(new Call(ADD_INTEGER, ImmutableList.of(new Reference(INTEGER, "expr"), new Constant(INTEGER, 2L))))),
                                                        filter(
                                                                comparison(LESS_THAN, new Reference(INTEGER, "expr"), new Constant(INTEGER, 6L)),
                                                                project(
                                                                        ImmutableMap.of("expr", expression(new Reference(INTEGER, "expr_0"))),
                                                                        project(project(project(
                                                                                ImmutableMap.of("expr_0", expression(new Call(ADD_INTEGER, ImmutableList.of(new Reference(INTEGER, "expr"), new Constant(INTEGER, 2L))))),
                                                                                filter(
                                                                                        comparison(LESS_THAN, new Reference(INTEGER, "expr"), new Constant(INTEGER, 6L)),
                                                                                        project(project(project(project(
                                                                                                ImmutableMap.of("expr", expression(new Constant(INTEGER, 1L))),
                                                                                                values())))))))))))))))));

        assertPlan(sql, CREATED, pattern);
    }

    @Test
    public void testLinearExpansionOfRowWiseSteps()
    {
        int depth = 5;
        int linear = 2 * depth + 1;
        // every step is row-wise in the recursive reference, so the node that is counted is copied once per level in each of the two chains
        assertThat(countNodes(recursion("SELECT n + 1 FROM t JOIN (VALUES 1) v(x) ON n >= x WHERE n < 3"), depth, JoinNode.class)).isEqualTo(linear);
        assertThat(countNodes(recursion("SELECT n + 1 FROM t LEFT JOIN (VALUES 1) v(x) ON n = x WHERE n < 3"), depth, JoinNode.class)).isEqualTo(linear);
        assertThat(countNodes(recursion("SELECT n + 1 FROM (VALUES 1) v(x) RIGHT JOIN t ON n = x WHERE n < 3"), depth, JoinNode.class)).isEqualTo(linear);
        assertThat(countNodes(recursion("SELECT n + 1 FROM t WHERE n IN (VALUES 1, 2) AND n < 3"), depth, ApplyNode.class)).isEqualTo(linear);
        assertThat(countNodes(recursion("SELECT n + 1 FROM t WHERE EXISTS (SELECT 1 FROM (VALUES 1) v(x) WHERE x = n) AND n < 3"), depth, ApplyNode.class)).isEqualTo(linear);
        assertThat(countNodes(recursion("SELECT n + CAST((SELECT count(*) FROM (VALUES 1) v(x) WHERE x = n) AS integer) FROM t WHERE n < 3"), depth, CorrelatedJoinNode.class)).isEqualTo(linear);
        assertThat(countNodes(recursion("SELECT n + x FROM t CROSS JOIN UNNEST(ARRAY[1, 2]) u(x) WHERE n < 3"), depth, UnnestNode.class)).isEqualTo(linear);
        assertThat(countNodes(recursion("SELECT n + x FROM t LEFT JOIN UNNEST(ARRAY[1, 2]) u(x) ON true WHERE n < 3"), depth, UnnestNode.class)).isEqualTo(linear);
    }

    @Test
    public void testExpansionOfStepsThatDoNotDistributeOverUnionAll()
    {
        int depth = 5;
        int quadratic = (depth + 1) * (depth + 2) / 2;
        String join = " JOIN (VALUES 1) v(x) ON n >= x";

        assertThat(countNodes(recursion("SELECT n + 1 FROM (SELECT n FROM t ORDER BY n LIMIT 1)" + join + " WHERE n < 3"), depth, JoinNode.class)).isEqualTo(quadratic);
        assertThat(countNodes(recursion("SELECT n + 1 FROM (SELECT n FROM t ORDER BY n OFFSET 1)" + join + " WHERE n < 3"), depth, JoinNode.class)).isEqualTo(quadratic);
        assertThat(countNodes(recursion("SELECT DISTINCT n + 1 FROM t" + join + " WHERE n < 3"), depth, JoinNode.class)).isEqualTo(quadratic);
        assertThat(countNodes(recursion("SELECT n + 1 FROM (SELECT n, row_number() OVER (ORDER BY n) rn FROM t)" + join + " WHERE rn = 1"), depth, JoinNode.class)).isEqualTo(quadratic);
        assertThat(countNodes(recursion("SELECT max(n) + 1 FROM t" + join + " HAVING max(n) < 3"), depth, JoinNode.class)).isEqualTo(quadratic);
        assertThat(countNodes(recursion("SELECT n + 1 FROM ((TABLE t) UNION ALL (SELECT 10)) u(n)" + join + " WHERE n < 3"), depth, JoinNode.class)).isEqualTo(quadratic);
        assertThat(countNodes(recursion("SELECT n + 1 FROM ((TABLE t) EXCEPT (SELECT 10)) u(n)" + join + " WHERE n < 3"), depth, JoinNode.class)).isEqualTo(quadratic);
    }

    @Test
    public void testExpansionOfStepsWithNonDeterministicExpressions()
    {
        int depth = 5;
        int quadratic = (depth + 1) * (depth + 2) / 2;
        String join = " JOIN (VALUES 1) v(x) ON n >= x";

        // in the path from the step to the recursive reference
        assertThat(countNodes(recursion("SELECT n + 1 FROM t" + join + " WHERE n < 3 AND random() < 2"), depth, JoinNode.class)).isEqualTo(quadratic);
        assertThat(countNodes(recursion("SELECT n + 1 + CAST(random() * 0 AS integer) FROM t" + join + " WHERE n < 3"), depth, JoinNode.class)).isEqualTo(quadratic);
        assertThat(countNodes(recursion("SELECT n + 1 FROM t JOIN (VALUES 1) v(x) ON n >= x AND random() < 2 WHERE n < 3"), depth, JoinNode.class)).isEqualTo(quadratic);

        // in other inputs of the step
        assertThat(countNodes(recursion("SELECT n + 1 FROM t JOIN (SELECT random(10) x) v ON n >= x WHERE n < 3"), depth, JoinNode.class)).isEqualTo(quadratic);
        assertThat(countNodes(recursion("SELECT n + 1 FROM t WHERE n < 3 AND EXISTS (SELECT 1 WHERE random() < 2)"), depth, ApplyNode.class)).isEqualTo(quadratic);
        assertThat(countNodes(recursion("SELECT n + CAST((SELECT count(*) FROM (VALUES 1) v(x) WHERE random() < 2 AND x = n) AS integer) FROM t WHERE n < 3"), depth, CorrelatedJoinNode.class)).isEqualTo(quadratic);
        assertThat(countNodes(recursion("SELECT n + 1 FROM t, UNNEST(ARRAY[random() < 2]) u(b) WHERE n < 3 AND b"), depth, UnnestNode.class)).isEqualTo(quadratic);

        // sampling has no expression, but is not deterministic either
        assertThat(countNodes(recursion("SELECT n + 1 FROM t JOIN (SELECT x FROM (VALUES 1) v(x) TABLESAMPLE BERNOULLI (50)) s ON n >= x WHERE n < 3"), depth, JoinNode.class)).isEqualTo(quadratic);
    }

    private static String recursion(String step)
    {
        return "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL " + step + ") SELECT * FROM t";
    }

    private int countNodes(@Language("SQL") String sql, int maxRecursionDepth, Class<? extends PlanNode> nodeType)
    {
        PlanTester planTester = getPlanTester();
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty("max_recursion_depth", Integer.toString(maxRecursionDepth))
                .build();
        Plan plan = planTester.inTransaction(session, transactionSession ->
                planTester.createPlan(transactionSession, sql, planTester.getPlanOptimizers(true), CREATED, NOOP, createPlanOptimizersStatsCollector()));
        return searchFrom(plan.getRoot()).where(nodeType::isInstance).findAll().size();
    }
}
