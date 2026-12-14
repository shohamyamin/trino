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
import io.trino.connector.CatalogHandle;
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.HashSet;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static io.trino.matching.Capture.newCapture;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.partitionedExchange;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.Patterns.Join.left;
import static io.trino.sql.planner.plan.Patterns.join;
import static io.trino.sql.planner.plan.Patterns.union;

/**
 * Place the tagged probe scans in one fragment. AddExchanges has already
 * established the join distribution and DeterminePartitionCount has sized it.
 */
public class MergeTaggedProbeExchanges
        implements Rule<JoinNode>
{
    private static final Capture<UnionNode> PROBE = newCapture();
    private static final Pattern<JoinNode> PATTERN = join()
            .matching(node -> node.getType() == INNER && node.getDistributionType().equals(Optional.of(PARTITIONED)) &&
                    node.getFilter().isEmpty() && node.getCriteria().size() == 2)
            .with(left().matching(union()
                    .matching(node -> node.getSources().size() >= 2 && node.getSources().size() <= MergeJoinLayers.MAX_MIXED_BRANCHES)
                    .capturedAs(PROBE)));

    @Override
    public Pattern<JoinNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Result apply(JoinNode join, Captures captures, Context context)
    {
        UnionNode probe = captures.get(PROBE);
        Symbol key = join.getCriteria().getFirst().getLeft();
        Symbol tag = join.getCriteria().getLast().getLeft();
        if (!tag.type().equals(INTEGER) || key.equals(tag)) {
            return Result.empty();
        }

        ImmutableList.Builder<PlanNode> sources = ImmutableList.builder();
        ImmutableListMultimap.Builder<Symbol, Symbol> mapping = ImmutableListMultimap.builder();
        Set<Constant> tags = new HashSet<>();
        Optional<CatalogHandle> catalog = Optional.empty();
        OptionalInt partitionCount = OptionalInt.empty();
        for (int index = 0; index < probe.getSources().size(); index++) {
            if (!(context.getLookup().resolve(probe.getSources().get(index)) instanceof ExchangeNode exchange) ||
                    exchange.getScope() != REMOTE || exchange.getType() != REPARTITION ||
                    exchange.getSources().size() != 1 || exchange.getOrderingScheme().isPresent()) {
                return Result.empty();
            }
            Symbol sourceKey = probe.getSymbolMapping().get(key).get(index);
            Symbol sourceTag = probe.getSymbolMapping().get(tag).get(index);
            PartitioningScheme scheme = exchange.getPartitioningScheme();
            if (!scheme.getPartitioning().equals(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(sourceKey, sourceTag))) ||
                    scheme.isReplicateNullsAndAny() || scheme.getBucketToPartition().isPresent() || scheme.getBucketCount().isPresent() ||
                    (index > 0 && !partitionCount.equals(scheme.getPartitionCount()))) {
                return Result.empty();
            }
            partitionCount = scheme.getPartitionCount();

            PlanNode source = exchange.getSources().getFirst();
            if (!(context.getLookup().resolve(source) instanceof ProjectNode project) ||
                    !(project.getAssignments().get(input(exchange, sourceTag)) instanceof Constant constant) ||
                    constant.value() == null || !tags.add(constant)) {
                return Result.empty();
            }
            Optional<CatalogHandle> scanCatalog = MergeJoinLayers.scanCatalog(project, context);
            if (scanCatalog.isEmpty() || (index > 0 && !catalog.equals(scanCatalog))) {
                return Result.empty();
            }
            catalog = scanCatalog;
            sources.add(source);
            for (Symbol output : probe.getOutputSymbols()) {
                mapping.put(output, input(exchange, probe.getSymbolMapping().get(output).get(index)));
            }
        }

        UnionNode union = new UnionNode(probe.getId(), sources.build(), mapping.build(), probe.getOutputSymbols());
        PartitioningScheme scheme = new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(key, tag)), union.getOutputSymbols())
                .withPartitionCount(partitionCount);
        ExchangeNode exchange = partitionedExchange(context.getIdAllocator().getNextId(), REMOTE, union, scheme);
        return Result.ofPlanNode(join.replaceChildren(ImmutableList.of(exchange, join.getRight())));
    }

    private static Symbol input(ExchangeNode exchange, Symbol output)
    {
        return exchange.getInputs().getFirst().get(exchange.getOutputSymbols().indexOf(output));
    }
}
