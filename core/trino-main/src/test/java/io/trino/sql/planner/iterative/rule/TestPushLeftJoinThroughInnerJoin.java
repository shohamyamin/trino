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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.PUSH_LEFT_JOIN_THROUGH_INNER_JOIN;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;

public class TestPushLeftJoinThroughInnerJoin
        extends BaseRuleTest
{
    @Test
    public void testPushLeftJoinThroughInnerJoin()
    {
        tester().assertThat(new PushLeftJoinThroughInnerJoin())
                .on(p -> {
                    Symbol aKey = p.symbol("a_key", BIGINT);
                    Symbol aValue = p.symbol("a_value", BIGINT);
                    Symbol bKey = p.symbol("b_key", BIGINT);
                    Symbol cKey = p.symbol("c_key", BIGINT);
                    Symbol cValue = p.symbol("c_value", BIGINT);
                    return p.join(
                            LEFT,
                            p.join(
                                    INNER,
                                    p.values(aKey, aValue),
                                    p.values(bKey),
                                    new EquiJoinClause(aKey, bKey)),
                            p.values(cKey, cValue),
                            comparison(GREATER_THAN, new Reference(BIGINT, "a_value"), new Reference(BIGINT, "c_value")),
                            new EquiJoinClause(aKey, cKey));
                })
                .matches(
                        join(INNER, builder -> builder
                                .equiCriteria("a_key", "b_key")
                                .left(join(LEFT, leftJoin -> leftJoin
                                        .equiCriteria("a_key", "c_key")
                                        .filter(comparison(GREATER_THAN, new Reference(BIGINT, "a_value"), new Reference(BIGINT, "c_value")))
                                        .left(values("a_key", "a_value"))
                                        .right(values("c_key", "c_value"))))
                                .right(values("b_key"))));
    }

    @Test
    public void testPushThroughInnerJoinOnOtherKey()
    {
        // The join with s does not filter the left join key, but the join with b below it does:
        // the left join is pushed through s first, then through b
        tester().assertThat(new PushLeftJoinThroughInnerJoin())
                .on(p -> {
                    Symbol aKey = p.symbol("a_key", BIGINT);
                    Symbol aOther = p.symbol("a_other", BIGINT);
                    Symbol bKey = p.symbol("b_key", BIGINT);
                    Symbol sKey = p.symbol("s_key", BIGINT);
                    Symbol cKey = p.symbol("c_key", BIGINT);
                    return p.join(
                            LEFT,
                            p.join(
                                    INNER,
                                    p.join(
                                            INNER,
                                            p.values(aKey, aOther),
                                            p.values(bKey),
                                            new EquiJoinClause(aKey, bKey)),
                                    p.values(sKey),
                                    new EquiJoinClause(aOther, sKey)),
                            p.values(cKey),
                            new EquiJoinClause(aKey, cKey));
                })
                .matches(
                        join(INNER, builder -> builder
                                .equiCriteria("a_other", "s_key")
                                .left(join(LEFT, leftJoin -> leftJoin
                                        .equiCriteria("a_key", "c_key")
                                        .left(join(INNER, innerJoin -> innerJoin
                                                .equiCriteria("a_key", "b_key")
                                                .left(values("a_key", "a_other"))
                                                .right(values("b_key"))))
                                        .right(values("c_key"))))
                                .right(values("s_key"))));
    }

    @Test
    public void testPushThroughIdentityProjection()
    {
        tester().assertThat(new PushLeftJoinThroughInnerJoin())
                .on(p -> {
                    Symbol aKey = p.symbol("a_key", BIGINT);
                    Symbol aValue = p.symbol("a_value", BIGINT);
                    Symbol bKey = p.symbol("b_key", BIGINT);
                    Symbol cKey = p.symbol("c_key", BIGINT);
                    return p.join(
                            LEFT,
                            p.project(
                                    Assignments.identity(aKey),
                                    p.join(
                                            INNER,
                                            p.values(aKey, aValue),
                                            p.values(bKey),
                                            new EquiJoinClause(aKey, bKey))),
                            p.values(cKey),
                            new EquiJoinClause(aKey, cKey));
                })
                .matches(
                        join(INNER, builder -> builder
                                .equiCriteria("a_key", "b_key")
                                .left(join(LEFT, leftJoin -> leftJoin
                                        .equiCriteria("a_key", "c_key")
                                        .left(values("a_key", "a_value"))
                                        .right(values("c_key"))))
                                .right(values("b_key"))));
    }

    @Test
    public void testDoesNotFireWithoutJoinOnLeftJoinKey()
    {
        // No dynamic filter of the inner join can reach c
        tester().assertThat(new PushLeftJoinThroughInnerJoin())
                .on(p -> {
                    Symbol aKey = p.symbol("a_key", BIGINT);
                    Symbol aOther = p.symbol("a_other", BIGINT);
                    Symbol bKey = p.symbol("b_key", BIGINT);
                    Symbol cKey = p.symbol("c_key", BIGINT);
                    return p.join(
                            LEFT,
                            p.join(
                                    INNER,
                                    p.values(aKey, aOther),
                                    p.values(bKey),
                                    new EquiJoinClause(aOther, bKey)),
                            p.values(cKey),
                            new EquiJoinClause(aKey, cKey));
                })
                .doesNotFire();
    }

    @Test
    public void testDoesNotFireWhenLeftJoinReferencesBuildSide()
    {
        tester().assertThat(new PushLeftJoinThroughInnerJoin())
                .on(p -> {
                    Symbol aKey = p.symbol("a_key", BIGINT);
                    Symbol bKey = p.symbol("b_key", BIGINT);
                    Symbol cKey = p.symbol("c_key", BIGINT);
                    return p.join(
                            LEFT,
                            p.join(
                                    INNER,
                                    p.values(aKey),
                                    p.values(bKey),
                                    new EquiJoinClause(aKey, bKey)),
                            p.values(cKey),
                            new EquiJoinClause(bKey, cKey));
                })
                .doesNotFire();

        tester().assertThat(new PushLeftJoinThroughInnerJoin())
                .on(p -> {
                    Symbol aKey = p.symbol("a_key", BIGINT);
                    Symbol bKey = p.symbol("b_key", BIGINT);
                    Symbol bValue = p.symbol("b_value", BIGINT);
                    Symbol cKey = p.symbol("c_key", BIGINT);
                    Symbol cValue = p.symbol("c_value", BIGINT);
                    return p.join(
                            LEFT,
                            p.join(
                                    INNER,
                                    p.values(aKey),
                                    p.values(bKey, bValue),
                                    new EquiJoinClause(aKey, bKey)),
                            p.values(cKey, cValue),
                            comparison(GREATER_THAN, new Reference(BIGINT, "b_value"), new Reference(BIGINT, "c_value")),
                            new EquiJoinClause(aKey, cKey));
                })
                .doesNotFire();
    }

    @Test
    public void testDoesNotFireWhenLeftJoinKeyIsOnInnerJoinBuildSide()
    {
        // Moving the left join to the build side would not let the dynamic filter reach c
        tester().assertThat(new PushLeftJoinThroughInnerJoin())
                .on(p -> {
                    Symbol aKey = p.symbol("a_key", BIGINT);
                    Symbol bKey = p.symbol("b_key", BIGINT);
                    Symbol cKey = p.symbol("c_key", BIGINT);
                    return p.join(
                            LEFT,
                            p.join(
                                    INNER,
                                    p.values(bKey),
                                    p.values(aKey),
                                    new EquiJoinClause(bKey, aKey)),
                            p.values(cKey),
                            new EquiJoinClause(aKey, cKey));
                })
                .doesNotFire();
    }

    @Test
    public void testDoesNotFireOnOtherJoinTypes()
    {
        tester().assertThat(new PushLeftJoinThroughInnerJoin())
                .on(p -> {
                    Symbol aKey = p.symbol("a_key", BIGINT);
                    Symbol bKey = p.symbol("b_key", BIGINT);
                    Symbol cKey = p.symbol("c_key", BIGINT);
                    return p.join(
                            LEFT,
                            p.join(
                                    LEFT,
                                    p.values(aKey),
                                    p.values(bKey),
                                    new EquiJoinClause(aKey, bKey)),
                            p.values(cKey),
                            new EquiJoinClause(aKey, cKey));
                })
                .doesNotFire();
    }

    @Test
    public void testDoesNotFireAfterDistributionIsDetermined()
    {
        tester().assertThat(new PushLeftJoinThroughInnerJoin())
                .on(p -> {
                    Symbol aKey = p.symbol("a_key", BIGINT);
                    Symbol bKey = p.symbol("b_key", BIGINT);
                    Symbol cKey = p.symbol("c_key", BIGINT);
                    return p.join(
                            LEFT,
                            p.join(
                                    INNER,
                                    p.values(aKey),
                                    p.values(bKey),
                                    ImmutableList.of(new EquiJoinClause(aKey, bKey)),
                                    ImmutableList.of(aKey),
                                    ImmutableList.of(),
                                    Optional.empty(),
                                    Optional.of(REPLICATED),
                                    ImmutableMap.of()),
                            p.values(cKey),
                            new EquiJoinClause(aKey, cKey));
                })
                .doesNotFire();
    }

    @Test
    public void testDoesNotFireWhenDisabled()
    {
        tester().assertThat(new PushLeftJoinThroughInnerJoin())
                .setSystemProperty(PUSH_LEFT_JOIN_THROUGH_INNER_JOIN, "false")
                .on(p -> {
                    Symbol aKey = p.symbol("a_key", BIGINT);
                    Symbol bKey = p.symbol("b_key", BIGINT);
                    Symbol cKey = p.symbol("c_key", BIGINT);
                    return p.join(
                            LEFT,
                            p.join(
                                    INNER,
                                    p.values(aKey),
                                    p.values(bKey),
                                    new EquiJoinClause(aKey, bKey)),
                            p.values(cKey),
                            new EquiJoinClause(aKey, cKey));
                })
                .doesNotFire();

        tester().assertThat(new PushLeftJoinThroughInnerJoin())
                .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "false")
                .on(p -> {
                    Symbol aKey = p.symbol("a_key", BIGINT);
                    Symbol bKey = p.symbol("b_key", BIGINT);
                    Symbol cKey = p.symbol("c_key", BIGINT);
                    return p.join(
                            LEFT,
                            p.join(
                                    INNER,
                                    p.values(aKey),
                                    p.values(bKey),
                                    new EquiJoinClause(aKey, bKey)),
                            p.values(cKey),
                            new EquiJoinClause(aKey, cKey));
                })
                .doesNotFire();
    }
}
