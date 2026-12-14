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
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import io.trino.connector.CatalogHandle;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.spi.type.FixedWidthType;
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.DistributionType;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getJoinMaxBroadcastTableSize;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.Patterns.union;

/**
 * Transposes the increasing join chains in an expanded recursive UNION ALL.
 * (A join B) union (C join D) becomes (A union C) join (B union D), with an
 * additional equality on the branch number. Each original input still runs
 * independently, but compatible layers share a hash join and its distribution.
 */
public class MergeJoinLayers
        implements Rule<UnionNode>
{
    static final int MAX_MIXED_BRANCHES = 4;

    private static final Pattern<UnionNode> PATTERN = union()
            .matching(node -> node.getSources().size() >= 4 && node.getOutputSymbols().size() == 2);

    @Override
    public Pattern<UnionNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Result apply(UnionNode node, Captures captures, Context context)
    {
        // Leave the base term and convergence check in place.
        List<Source> sources = new ArrayList<>();
        List<Branch> chains = new ArrayList<>();
        boolean mixed = false;
        BuildBudget budget = new BuildBudget(getJoinMaxBroadcastTableSize(context.getSession()).toBytes());
        for (int index = 0; index < node.getSources().size(); index++) {
            Source source = new Source(node.getSources().get(index), node.sourceOutputLayout(index));
            if (index > 0 && index < node.getSources().size() - 1) {
                Optional<Branch> branch = match(source, index, context);
                if (branch.isPresent() && branch.get().depth() == index && branch.get().canMergeRoot()) {
                    boolean nextMixed = branch.get().partitionedLayers() > 0;
                    if (mixed != nextMixed) {
                        sources.addAll(merge(chains, false, mixed, budget, context));
                        chains.clear();
                        mixed = nextMixed;
                    }
                    chains.add(branch.get());
                    continue;
                }
            }
            sources.addAll(merge(chains, false, mixed, budget, context));
            chains.clear();
            sources.add(source);
        }
        if (sources.size() == node.getSources().size()) {
            return Result.empty();
        }
        return Result.ofPlanNode(unionSources(sources, node.getOutputSymbols(), context));
    }

    static Optional<CatalogHandle> scanCatalog(PlanNode node, Context context)
    {
        // Keep leaf expressions and predicates on their own scans, including row filters and masks.
        while (node instanceof ProjectNode || node instanceof FilterNode) {
            node = context.getLookup().resolve(node.getSources().getFirst());
        }
        if (node instanceof TableScanNode scan && !scan.isUpdateTarget() && scan.getUseConnectorNodePartitioning().equals(Optional.of(false))) {
            return Optional.of(scan.getTable().catalogHandle());
        }
        return Optional.empty();
    }

    private static Optional<Branch> match(Source source, int index, Context context)
    {
        PlanNode node = context.getLookup().resolve(source.node());
        if (!(node instanceof JoinNode join)) {
            return scanCatalog(node, context).map(catalog -> new Branch(source, index, catalog, 0, 0, Optional.empty()));
        }
        if (join.getType() != INNER || join.getCriteria().size() != 1 || join.getFilter().isPresent() ||
                !join.getDynamicFilters().isEmpty() || join.getDistributionType().isEmpty()) {
            return Optional.empty();
        }

        // At every step one value survives from each side. Pass it and the join key
        // down to the next layer; the same input symbol can serve both purposes.
        boolean probeFirst = join.getLeftOutputSymbols().contains(source.layout().getFirst());
        Symbol probeValue = source.layout().get(probeFirst ? 0 : 1);
        Symbol buildValue = source.layout().get(probeFirst ? 1 : 0);
        if (!join.getLeftOutputSymbols().contains(probeValue) || !join.getRightOutputSymbols().contains(buildValue)) {
            return Optional.empty();
        }
        EquiJoinClause clause = join.getCriteria().getFirst();
        if (!clause.getLeft().type().equals(clause.getRight().type()) ||
                !(clause.getRight().type() instanceof FixedWidthType) || !(buildValue.type() instanceof FixedWidthType)) {
            return Optional.empty();
        }
        Optional<Branch> probe = match(new Source(join.getLeft(), ImmutableList.of(probeValue, clause.getLeft())), index, context);
        Optional<Branch> build = match(new Source(join.getRight(), ImmutableList.of(buildValue, clause.getRight())), index, context);
        if (probe.isEmpty() || build.isEmpty() || !probe.get().catalog().equals(build.get().catalog()) ||
                (probe.get().depth() > 0 && build.get().depth() > 0)) {
            return Optional.empty();
        }

        int depth = probe.get().depth() + build.get().depth() + 1;
        DistributionType distribution = join.getDistributionType().orElseThrow();
        int partitionedLayers = probe.get().partitionedLayers() + build.get().partitionedLayers() + (distribution == PARTITIONED ? 1 : 0);
        Layer layer = new Layer(probe.get(), build.get(), probeFirst, distribution);
        return Optional.of(new Branch(source, index, probe.get().catalog(), depth, partitionedLayers, Optional.of(layer)));
    }

    private static List<Source> merge(List<Branch> branches, boolean tagged, boolean mixed, BuildBudget budget, Context context)
    {
        ImmutableList.Builder<Source> sources = ImmutableList.builder();
        for (int start = 0; start < branches.size(); ) {
            Branch first = branches.get(start);
            int end = start;
            double buildSize = 0;
            while (end < branches.size() && (!mixed || end - start < MAX_MIXED_BRANCHES) && first.compatibleWith(branches.get(end), mixed)) {
                double candidateSize = buildSize + branches.get(end).layer().orElseThrow().taggedBuildSize(context);
                if (!(candidateSize <= budget.remaining)) {
                    // This also excludes unknown estimates.
                    break;
                }
                buildSize = candidateSize;
                end++;
            }
            if (end - start < 2) {
                sources.add(tagged ? first.tagged(context) : first.source());
                start++;
                continue;
            }
            // Each mixed root owns one budget. All its descendants, including
            // replicated layers and sibling groups, draw from the same balance.
            BuildBudget groupBudget = mixed && !tagged ? new BuildBudget(budget.remaining) : budget;
            if (mixed) {
                groupBudget.remaining -= buildSize;
            }
            List<Layer> layers = branches.subList(start, end).stream()
                    .map(branch -> branch.layer().orElseThrow())
                    .collect(toImmutableList());
            List<Branch> probes = layers.stream().map(Layer::probe).collect(toImmutableList());
            List<Branch> builds = layers.stream().map(Layer::build).collect(toImmutableList());
            List<Source> probeInputs = mixed
                    ? probes.stream().map(branch -> branch.tagged(context)).collect(toImmutableList())
                    : merge(probes, true, false, budget, context);
            Source probe = combine(probeInputs, context);
            Source build = combine(merge(builds, true, mixed, groupBudget, context), context);
            Symbol probeValue = probe.layout().getFirst();
            Symbol buildValue = build.layout().getFirst();
            Symbol tag = probe.layout().getLast();
            JoinNode join = new JoinNode(
                    context.getIdAllocator().getNextId(),
                    INNER,
                    probe.node(),
                    build.node(),
                    ImmutableList.of(
                            new EquiJoinClause(probe.layout().get(1), build.layout().get(1)),
                            new EquiJoinClause(tag, build.layout().getLast())),
                    tagged ? ImmutableList.of(probeValue, tag) : ImmutableList.of(probeValue),
                    ImmutableList.of(buildValue),
                    false,
                    Optional.empty(),
                    Optional.of(layers.getFirst().distribution()),
                    Optional.empty(),
                    ImmutableMap.of(),
                    Optional.empty());
            List<Symbol> layout = layers.getFirst().probeFirst() ? ImmutableList.of(probeValue, buildValue) : ImmutableList.of(buildValue, probeValue);
            sources.add(new Source(join, tagged ? ImmutableList.<Symbol>builder().addAll(layout).add(tag).build() : layout));
            start = end;
        }
        return sources.build();
    }

    private static Source combine(List<Source> inputs, Context context)
    {
        if (inputs.size() == 1) {
            return inputs.getFirst();
        }
        List<Symbol> outputs = inputs.getFirst().layout().stream()
                .map(context.getSymbolAllocator()::newSymbol)
                .collect(toImmutableList());
        return new Source(unionSources(inputs, outputs, context), outputs);
    }

    private static UnionNode unionSources(List<Source> inputs, List<Symbol> outputs, Context context)
    {
        ImmutableListMultimap.Builder<Symbol, Symbol> mapping = ImmutableListMultimap.builder();
        for (Source input : inputs) {
            for (int i = 0; i < outputs.size(); i++) {
                mapping.put(outputs.get(i), input.layout().get(i));
            }
        }
        return new UnionNode(
                context.getIdAllocator().getNextId(),
                inputs.stream().map(Source::node).collect(toImmutableList()),
                mapping.build(),
                outputs);
    }

    private record Source(PlanNode node, List<Symbol> layout) {}

    private static final class BuildBudget
    {
        private double remaining;

        private BuildBudget(double remaining)
        {
            this.remaining = remaining;
        }
    }

    private record Layer(Branch probe, Branch build, boolean probeFirst, DistributionType distribution)
    {
        public Optional<DistributionType> residual()
        {
            return build.layer().map(Layer::distribution);
        }

        public double taggedBuildSize(Context context)
        {
            PlanNodeStatsEstimate stats = context.getStatsProvider().getStats(build.source().node());
            return stats.getOutputSizeInBytes(build.source().layout()) + (INTEGER.getFixedSize() + 1) * stats.getOutputRowCount();
        }
    }

    private record Branch(Source source, int index, CatalogHandle catalog, int depth, int partitionedLayers, Optional<Layer> layer)
    {
        public boolean canMergeRoot()
        {
            if (partitionedLayers == 0) {
                return true;
            }
            if (partitionedLayers == depth) {
                return false;
            }
            // AddExchanges speculatively plans a partitioned probe union's inputs.
            // Keep these shallow so only the build, with concrete partitioning, recurses.
            for (Optional<Layer> current = layer; current.isPresent(); current = current.get().build().layer()) {
                if (current.get().probe().layer().isPresent()) {
                    return false;
                }
            }
            return true;
        }

        public boolean compatibleWith(Branch other, boolean mixed)
        {
            return layer.isPresent() && other.layer().isPresent() &&
                    catalog.equals(other.catalog()) &&
                    layer.get().distribution() == other.layer().get().distribution() &&
                    (!mixed || layer.get().residual().equals(other.layer().get().residual())) &&
                    layer.get().probeFirst() == other.layer().get().probeFirst() &&
                    layer.get().probe().source().layout().getLast().type().equals(other.layer().get().probe().source().layout().getLast().type());
        }

        public Source tagged(Context context)
        {
            Symbol tag = context.getSymbolAllocator().newSymbol("branch", INTEGER);
            Assignments assignments = Assignments.builder()
                    .putIdentities(source.layout())
                    .put(tag, new Constant(INTEGER, (long) index))
                    .build();
            return new Source(
                    new ProjectNode(context.getIdAllocator().getNextId(), source.node(), assignments),
                    ImmutableList.of(source.layout().getFirst(), source.layout().getLast(), tag));
        }
    }
}
