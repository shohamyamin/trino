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

import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.isEnableDynamicFiltering;
import static io.trino.SystemSessionProperties.isPushLeftJoinThroughInnerJoin;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.Patterns.join;
import static io.trino.sql.planner.plan.Patterns.Join.type;

/**
 * Pushes a left join below an inner join on its outer side, when the left join
 * only refers to the probe side of the inner join:
 * <pre>
 * - LeftJoin (a.k = c.k)
 *     - InnerJoin (a.k = b.k)
 *         - A
 *         - B
 *     - C
 * </pre>
 * is rewritten to:
 * <pre>
 * - InnerJoin (a.k = b.k)
 *     - LeftJoin (a.k = c.k)
 *         - A
 *         - C
 *     - B
 * </pre>
 * The two plans are equivalent when the left join criteria and filter refer only
 * to symbols of A and C, and both filters are deterministic.
 * <p>
 * Decorrelated subqueries have the first shape: C is the subquery, grouped by the
 * correlation key, and B is a selective dimension joined with the outer relation.
 * In the first shape, the dynamic filter of the join with B only reaches A. In the
 * second shape, it is pushed through the left join criteria into C as well, so C
 * only reads the rows for the keys that B lets through.
 * <p>
 * The rule only fires when this is the case: when dynamic filtering is enabled and
 * the inner join (or an inner join on its probe side, reached by firing the rule
 * repeatedly) joins B on an A symbol that is also a left join key.
 * It must run after join reordering, so that it does not change the chosen order
 * of the inner joins, and before join distribution types are determined.
 */
public class PushLeftJoinThroughInnerJoin
        implements Rule<JoinNode>
{
    private static final Pattern<JoinNode> PATTERN = join()
            .with(type().equalTo(LEFT));

    @Override
    public Pattern<JoinNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public boolean isEnabled(Session session)
    {
        return isPushLeftJoinThroughInnerJoin(session) && isEnableDynamicFiltering(session);
    }

    @Override
    public Result apply(JoinNode leftJoin, Captures captures, Context context)
    {
        if (leftJoin.getCriteria().isEmpty() || !isCandidate(leftJoin) || !leftJoin.getFilter().map(DeterminismEvaluator::isDeterministic).orElse(true)) {
            return Result.empty();
        }

        Optional<JoinNode> resolvedInnerJoin = resolveInnerJoin(leftJoin.getLeft(), context.getLookup());
        if (resolvedInnerJoin.isEmpty()) {
            return Result.empty();
        }
        JoinNode innerJoin = resolvedInnerJoin.get();
        if (!innerJoin.getFilter().map(DeterminismEvaluator::isDeterministic).orElse(true)) {
            return Result.empty();
        }

        PlanNode probe = innerJoin.getLeft();
        PlanNode build = innerJoin.getRight();
        Set<Symbol> probeSymbols = ImmutableSet.copyOf(probe.getOutputSymbols());

        // The left join must refer only to the probe side of the inner join and to its own inner side
        Set<Symbol> outerKeys = leftJoin.getCriteria().stream()
                .map(EquiJoinClause::getLeft)
                .collect(toImmutableSet());
        if (!probeSymbols.containsAll(outerKeys)) {
            return Result.empty();
        }
        if (leftJoin.getFilter().isPresent()) {
            Set<Symbol> allowed = ImmutableSet.<Symbol>builder()
                    .addAll(probeSymbols)
                    .addAll(leftJoin.getRight().getOutputSymbols())
                    .build();
            if (!allowed.containsAll(extractUnique(leftJoin.getFilter().get()))) {
                return Result.empty();
            }
        }

        if (!joinsOnAnyKey(innerJoin, outerKeys, context.getLookup())) {
            return Result.empty();
        }

        // Symbols of the probe side needed above the new left join
        Set<Symbol> neededAbove = ImmutableSet.<Symbol>builder()
                .addAll(leftJoin.getOutputSymbols())
                .addAll(innerJoin.getCriteria().stream().map(EquiJoinClause::getLeft).iterator())
                .addAll(innerJoin.getFilter().map(filter -> extractUnique(filter)).orElse(ImmutableSet.of()))
                .build();
        List<Symbol> newLeftJoinLeftOutputs = probe.getOutputSymbols().stream()
                .filter(neededAbove::contains)
                .collect(toImmutableList());

        JoinNode newLeftJoin = new JoinNode(
                leftJoin.getId(),
                LEFT,
                probe,
                leftJoin.getRight(),
                leftJoin.getCriteria(),
                newLeftJoinLeftOutputs,
                leftJoin.getRightOutputSymbols(),
                leftJoin.isMaySkipOutputDuplicates(),
                leftJoin.getFilter(),
                Optional.empty(),
                Optional.empty(),
                leftJoin.getDynamicFilters(),
                Optional.empty());

        Set<Symbol> outputs = ImmutableSet.copyOf(leftJoin.getOutputSymbols());
        JoinNode newInnerJoin = new JoinNode(
                innerJoin.getId(),
                INNER,
                newLeftJoin,
                build,
                innerJoin.getCriteria(),
                newLeftJoin.getOutputSymbols().stream()
                        .filter(outputs::contains)
                        .collect(toImmutableList()),
                innerJoin.getRightOutputSymbols().stream()
                        .filter(outputs::contains)
                        .collect(toImmutableList()),
                leftJoin.isMaySkipOutputDuplicates(),
                innerJoin.getFilter(),
                Optional.empty(),
                Optional.empty(),
                innerJoin.getDynamicFilters(),
                Optional.empty());

        return Result.ofPlanNode(newInnerJoin);
    }

    /**
     * Whether the inner join produces a dynamic filter on one of the keys, either itself or through
     * an inner join on its probe side which the rule can reach by firing again.
     */
    private static boolean joinsOnAnyKey(JoinNode innerJoin, Set<Symbol> keys, Lookup lookup)
    {
        if (innerJoin.getCriteria().stream().map(EquiJoinClause::getLeft).anyMatch(keys::contains)) {
            return true;
        }
        return resolveInnerJoin(innerJoin.getLeft(), lookup)
                .filter(probeJoin -> probeJoin.getLeft().getOutputSymbols().containsAll(keys))
                .map(probeJoin -> joinsOnAnyKey(probeJoin, keys, lookup))
                .orElse(false);
    }

    private static Optional<JoinNode> resolveInnerJoin(PlanNode node, Lookup lookup)
    {
        PlanNode resolved = lookup.resolve(node);
        // Look through identity projections that only prune symbols
        if (resolved instanceof ProjectNode project && project.getAssignments().isIdentity()) {
            resolved = lookup.resolve(project.getSource());
        }
        if (resolved instanceof JoinNode join
                && join.getType() == INNER
                && !join.getCriteria().isEmpty()
                && isCandidate(join)) {
            return Optional.of(join);
        }
        return Optional.empty();
    }

    private static boolean isCandidate(JoinNode join)
    {
        // Join distribution, spilling and dynamic filters are decided after this rule runs
        return join.getDistributionType().isEmpty()
                && join.isSpillable().isEmpty()
                && join.getDynamicFilters().isEmpty();
    }
}
