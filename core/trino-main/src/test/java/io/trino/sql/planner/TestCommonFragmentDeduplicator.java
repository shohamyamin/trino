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

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.plugin.tpch.TpchConnectorFactory;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import static io.trino.SystemSessionProperties.DEFAULT_FILTER_FACTOR_ENABLED;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.SHARE_COMMON_FRAGMENTS;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestCommonFragmentDeduplicator
{
    @Language("SQL")
    private static final String SELF_JOIN =
            """
            WITH t AS (SELECT orderkey % 5000 k, sum(quantity) quantity FROM lineitem GROUP BY orderkey % 5000)
            SELECT a.k, a.quantity, b.quantity
            FROM t a JOIN t b ON a.k = b.k + 1
            """;

    private PlanTester planTester;

    @BeforeAll
    public void setUp()
    {
        Session session = testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema(TINY_SCHEMA_NAME)
                .setSystemProperty("join_distribution_type", "PARTITIONED")
                .build();
        planTester = PlanTester.create(session);
        planTester.createCatalog(TEST_CATALOG_NAME, new TpchConnectorFactory(), ImmutableMap.of());
    }

    @AfterAll
    public void tearDown()
    {
        planTester.close();
        planTester = null;
    }

    @Test
    public void testSharedWithoutRetries()
    {
        assertThat(fragmentCount("NONE", true)).isLessThan(fragmentCount("NONE", false));
    }

    @Test
    public void testNotSharedWithRetries()
    {
        // the fault-tolerant scheduler does not support fragments that have several consumers
        assertThat(fragmentCount("TASK", true)).isEqualTo(fragmentCount("TASK", false));
        assertThat(fragmentCount("QUERY", true)).isEqualTo(fragmentCount("QUERY", false));
    }

    @Test
    public void testZeroColumnBuildWithUnknownRowCount()
    {
        @Language("SQL") String sql =
                """
                WITH t AS (SELECT * FROM orders WHERE regexp_like(comment, 'special.*requests'))
                SELECT count(*) FROM nation CROSS JOIN t a CROSS JOIN t b
                """;
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(DEFAULT_FILTER_FACTOR_ENABLED, "false")
                .build();
        assertThat(fragmentCount(session, true, sql)).isEqualTo(fragmentCount(session, false, sql));

        Session estimated = Session.builder(session).setSystemProperty(DEFAULT_FILTER_FACTOR_ENABLED, "true").build();
        assertThat(fragmentCount(estimated, true, sql)).isLessThan(fragmentCount(estimated, false, sql));
    }

    private int fragmentCount(String retryPolicy, boolean share)
    {
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(RETRY_POLICY, retryPolicy)
                .build();
        return fragmentCount(session, share, SELF_JOIN);
    }

    private int fragmentCount(Session session, boolean share, @Language("SQL") String sql)
    {
        Session testSession = Session.builder(session).setSystemProperty(SHARE_COMMON_FRAGMENTS, Boolean.toString(share)).build();
        return planTester.inTransaction(testSession, transactionSession -> {
            Plan plan = planTester.createPlan(transactionSession, sql, planTester.getPlanOptimizers(false), OPTIMIZED_AND_VALIDATED, NOOP, createPlanOptimizersStatsCollector());
            return planTester.createSubPlans(transactionSession, plan, false).getAllFragments().size();
        });
    }
}
