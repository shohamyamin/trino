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
package io.trino.execution.scheduler;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.cost.StatsAndCosts;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.execution.scheduler.StageManager.getSubPlansInTopologicalOrder;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static org.assertj.core.api.Assertions.assertThat;

class TestStageManager
{
    @Test
    void testSharedSubtreeNotExpandedPerConsumer()
    {
        AtomicInteger leafVisits = new AtomicInteger();
        SubPlan leaf = new SubPlan(fragment("5"), ImmutableList.of())
        {
            @Override
            public List<SubPlan> getChildren()
            {
                leafVisits.incrementAndGet();
                return super.getChildren();
            }
        };
        SubPlan middle = subPlan("4", leaf);
        SubPlan shared = subPlan("3", middle);
        SubPlan left = subPlan("1", shared);
        SubPlan right = subPlan("2", shared);
        SubPlan root = subPlan("0", left, right);

        assertThat(getSubPlansInTopologicalOrder(root)).containsExactly(root, right, left, shared, middle, leaf);
        assertThat(leafVisits.get()).isEqualTo(1);
    }

    private static SubPlan subPlan(String id, SubPlan... children)
    {
        return new SubPlan(fragment(id), ImmutableList.copyOf(children));
    }

    private static PlanFragment fragment(String id)
    {
        return new PlanFragment(
                new PlanFragmentId(id),
                new ValuesNode(new PlanNodeId(id), 1),
                ImmutableSet.of(),
                SINGLE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), ImmutableList.of()),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
    }
}
