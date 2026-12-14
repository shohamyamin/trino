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
import io.trino.metadata.TableHandle;
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.testing.TestingMetadata.TestingTableHandle;
import io.trino.testing.TestingTransactionHandle;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.assertions.PlanMatchPattern.exchange;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.union;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.TestingHandles.createTestCatalogHandle;

public class TestMergeTaggedProbeExchanges
        extends BaseRuleTest
{
    private static final DynamicFilterId FILTER = new DynamicFilterId("df");

    private enum Variant
    {
        COMPATIBLE,
        REVERSED_HASH_KEYS,
        DIFFERENT_COUNT,
        MISSING_COUNT,
        BUCKET_MAPPING,
        REPLICATE_NULLS,
        ARBITRARY,
        DIFFERENT_CATALOG,
        CONNECTOR_PARTITIONED,
        LOCAL_EXCHANGE,
        MULTIPLE_SOURCES,
        NON_LITERAL_TAG,
        DUPLICATE_TAG,
    }

    @Test
    public void testPreservesMappingsAndDynamicFilters()
    {
        tester().assertThat(new MergeTaggedProbeExchanges())
                .on(p -> plan(p, Variant.COMPATIBLE))
                .matches(node(JoinNode.class,
                        exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.of(7),
                                union(project(node(TableScanNode.class)), project(node(TableScanNode.class)))
                                        .with(UnionNode.class, union -> union.sourceOutputLayout(0).equals(List.of(new Symbol(BIGINT, "key1"), new Symbol(INTEGER, "tag1"))) &&
                                                union.sourceOutputLayout(1).equals(List.of(new Symbol(BIGINT, "key2"), new Symbol(INTEGER, "tag2")))))
                                .with(ExchangeNode.class, exchange -> exchange.getPartitioningScheme().getPartitioning().equals(
                                        Partitioning.create(FIXED_HASH_DISTRIBUTION, List.of(new Symbol(BIGINT, "key"), new Symbol(INTEGER, "tag"))))),
                        values("build", "build_tag"))
                        .with(JoinNode.class, join -> join.getDynamicFilters().equals(ImmutableMap.of(FILTER, new Symbol(BIGINT, "build")))));
    }

    @ParameterizedTest
    @EnumSource(value = Variant.class, mode = EnumSource.Mode.EXCLUDE, names = "COMPATIBLE")
    public void testIncompatibleInput(Variant variant)
    {
        tester().assertThat(new MergeTaggedProbeExchanges())
                .on(p -> plan(p, variant))
                .doesNotFire();
    }

    private static JoinNode plan(PlanBuilder p, Variant variant)
    {
        Symbol key = p.symbol("key");
        Symbol tag = p.symbol("tag", INTEGER);
        Symbol build = p.symbol("build");
        Symbol buildTag = p.symbol("build_tag", INTEGER);
        UnionNode probe = p.union(
                ImmutableListMultimap.<Symbol, Symbol>builder()
                        .putAll(key, p.symbol("alias1"), p.symbol("alias2"))
                        .putAll(tag, p.symbol("branch1", INTEGER), p.symbol("branch2", INTEGER))
                        .build(),
                ImmutableList.of(input(p, 1, Variant.COMPATIBLE), input(p, 2, variant)));
        return p.join(
                INNER,
                probe,
                p.values(build, buildTag),
                ImmutableList.of(new EquiJoinClause(key, build), new EquiJoinClause(tag, buildTag)),
                ImmutableList.of(key),
                ImmutableList.of(build),
                Optional.empty(),
                Optional.of(PARTITIONED),
                ImmutableMap.of(FILTER, build));
    }

    private static ExchangeNode input(PlanBuilder p, int index, Variant variant)
    {
        Symbol key = p.symbol("key" + index);
        Symbol tag = p.symbol("tag" + index, INTEGER);
        Symbol column = p.symbol("column" + index, INTEGER);
        TableHandle table = variant == Variant.DIFFERENT_CATALOG
                ? new TableHandle(createTestCatalogHandle("other"), new TestingTableHandle(), TestingTransactionHandle.create())
                : TEST_TABLE_HANDLE;
        PlanNode scan = p.tableScan(builder -> builder
                .setTableHandle(table)
                .setSymbols(List.of(key, column))
                .setAssignmentsForSymbols(List.of(key, column))
                .setUseConnectorNodePartitioning(Optional.of(variant == Variant.CONNECTOR_PARTITIONED)));
        long tagValue = variant == Variant.DUPLICATE_TAG ? 1 : index;
        PlanNode source = p.project(Assignments.builder()
                .putIdentity(key)
                .put(tag, variant == Variant.NON_LITERAL_TAG ? column.toSymbolReference() : new Constant(INTEGER, tagValue))
                .build(), scan);
        Symbol alias = p.symbol("alias" + index);
        Symbol branch = p.symbol("branch" + index, INTEGER);
        List<Symbol> outputs = List.of(branch, alias);
        PartitioningScheme scheme = new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, List.of(alias, branch)), outputs)
                .withPartitionCount(OptionalInt.of(7));
        PartitioningScheme inputScheme = switch (variant) {
            case REVERSED_HASH_KEYS -> new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, outputs), outputs).withPartitionCount(OptionalInt.of(7));
            case DIFFERENT_COUNT -> scheme.withPartitionCount(OptionalInt.of(8));
            case MISSING_COUNT -> scheme.withPartitionCount(OptionalInt.empty());
            case BUCKET_MAPPING -> scheme.withBucketToPartition(Optional.of(new int[] {0, 1}));
            case REPLICATE_NULLS -> new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, List.of(alias)), outputs, true, Optional.empty(), OptionalInt.empty(), OptionalInt.of(7));
            case ARBITRARY -> new PartitioningScheme(Partitioning.create(FIXED_ARBITRARY_DISTRIBUTION, List.of()), outputs).withPartitionCount(OptionalInt.of(7));
            case COMPATIBLE, DIFFERENT_CATALOG, CONNECTOR_PARTITIONED, LOCAL_EXCHANGE, MULTIPLE_SOURCES, NON_LITERAL_TAG, DUPLICATE_TAG -> scheme;
        };
        return p.exchange(exchange -> {
            exchange.scope(variant == Variant.LOCAL_EXCHANGE ? LOCAL : REMOTE)
                    .type(REPARTITION)
                    .addSource(source)
                    .addInputsSet(tag, key)
                    .partitioningScheme(inputScheme);
            if (variant == Variant.MULTIPLE_SOURCES) {
                Symbol otherTag = p.symbol("other_tag", INTEGER);
                Symbol otherKey = p.symbol("other_key");
                exchange.addSource(p.values(otherTag, otherKey)).addInputsSet(otherTag, otherKey);
            }
        });
    }
}
