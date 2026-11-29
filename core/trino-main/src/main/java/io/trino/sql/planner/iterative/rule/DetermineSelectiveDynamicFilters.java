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

import io.trino.Session;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsProvider;
import io.trino.cost.SymbolStatsEstimate;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;

import static io.trino.SystemSessionProperties.getDynamicFilteringSelectiveJoinBuildRatioThreshold;
import static io.trino.SystemSessionProperties.isEnableDynamicFiltering;
import static io.trino.sql.planner.plan.Patterns.join;
import static java.lang.Double.isFinite;
import static java.lang.Math.min;

/**
 * Marks joins whose dynamic filters are estimated to keep only a small fraction of the probe side
 * keys. The dynamic filters of such joins are collected with larger limits (see
 * {@code dynamic-filtering.selective-join-limit-multiplier}): a large set of build side keys that
 * removes most of the probe side pays for its collection, while the same set collected from a build
 * side that covers most of the probe keys only adds work to the scan.
 * <p>
 * A dynamic filter is selective when the number of distinct build side keys is at most a configured
 * fraction of the number of distinct probe side keys. Unknown estimates never mark a join.
 * <p>
 * Must run after the final join order, distribution types and dynamic filters are decided.
 */
public class DetermineSelectiveDynamicFilters
        implements Rule<JoinNode>
{
    private static final Pattern<JoinNode> PATTERN = join()
            .matching(join -> !join.getDynamicFilters().isEmpty() && !join.isSelectiveDynamicFilters());

    @Override
    public Pattern<JoinNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public boolean isEnabled(Session session)
    {
        return isEnableDynamicFiltering(session) && getDynamicFilteringSelectiveJoinBuildRatioThreshold(session) > 0;
    }

    @Override
    public Result apply(JoinNode join, Captures captures, Context context)
    {
        double threshold = getDynamicFilteringSelectiveJoinBuildRatioThreshold(context.getSession());
        StatsProvider statsProvider = context.getStatsProvider();
        PlanNodeStatsEstimate probeStats = statsProvider.getStats(join.getLeft());
        PlanNodeStatsEstimate buildStats = statsProvider.getStats(join.getRight());

        for (EquiJoinClause clause : join.getCriteria()) {
            if (!join.getDynamicFilters().containsValue(clause.getRight())) {
                continue;
            }
            double probeKeys = distinctKeys(probeStats, clause.getLeft());
            double buildKeys = min(distinctKeys(buildStats, clause.getRight()), buildStats.getOutputRowCount());
            if (isFinite(probeKeys) && isFinite(buildKeys) && probeKeys > 0 && buildKeys / probeKeys <= threshold) {
                return Result.ofPlanNode(join.withSelectiveDynamicFilters(true));
            }
        }
        return Result.empty();
    }

    private static double distinctKeys(PlanNodeStatsEstimate stats, Symbol symbol)
    {
        SymbolStatsEstimate symbolStats = stats.getSymbolStatistics(symbol);
        return min(symbolStats.getDistinctValuesCount(), stats.getOutputRowCount());
    }
}
