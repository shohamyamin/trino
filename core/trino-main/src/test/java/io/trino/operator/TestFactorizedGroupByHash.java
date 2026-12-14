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
package io.trino.operator;

import com.google.common.collect.Collections2;
import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.GroupedAggregator;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongDecimalsBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.UpdateMemory.NOOP;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestFactorizedGroupByHash
{
    private static final FlatHashStrategyCompiler COMPILER = new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators()));
    private static final List<Type> TYPES = ImmutableList.of(INTEGER, DATE, VARCHAR);

    @Test
    void testKeyOrderNullsAndConflictingLabels()
    {
        for (Type number : ImmutableList.<Type>of(INTEGER, BIGINT)) {
            List<Type> types = ImmutableList.of(number, DATE, createVarcharType(50));
            Block numbers = number.equals(INTEGER)
                    ? createIntsBlock(1, 1, 1, 1, 1, 1, null, null, null, 1, 2)
                    : createLongsBlock(Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE, null, null, null, Long.MIN_VALUE, Long.MAX_VALUE);
            Page input = new Page(
                    numbers,
                    createIntsBlock(Integer.MIN_VALUE, Integer.MAX_VALUE, -1, 0, null, null, null, null, null, 0, 0),
                    createStringsBlock("x", "x", "x", "x", "x", "x", null, "", null, "y", "x"));
            for (List<Integer> order : Collections2.permutations(ImmutableList.of(0, 1, 2))) {
                List<Type> orderedTypes = order.stream().map(types::get).collect(toImmutableList());
                Page page = input.getColumns(Ints.toArray(order));
                GroupByHash actual = new FactorizedGroupByHash(orderedTypes, 1, COMPILER, NOOP);
                GroupByHash expected = generic(orderedTypes);
                assertThat(actual.addPage(page).process()).isTrue();
                assertThat(ids(actual, page)).isEqualTo(ids(expected, page));
                assertGroups(actual, expected, orderedTypes);
            }
        }
    }

    @Test
    void testDictionaryReplacement()
    {
        GroupByHash actual = new FactorizedGroupByHash(TYPES, 1, COMPILER, NOOP);
        GroupByHash expected = generic(TYPES);
        for (String label : ImmutableList.of("first", "second", "first")) {
            Page page = new Page(
                    RunLengthEncodedBlock.create(createIntsBlock(1), 4),
                    createIntsBlock(0, 0, 1, 0),
                    DictionaryBlock.create(4, createStringsBlock(label, null), new int[] {0, 1, 0, 0}));
            assertThat(ids(actual, page)).isEqualTo(ids(expected, page));
        }
        // The same tuple ids recur after crossing a record batch boundary during output.
        Block numbers = createIntsBlock(IntStream.range(0, 2048).boxed().toList());
        Block labels = RunLengthEncodedBlock.create(createStringsBlock("shared label"), numbers.getPositionCount());
        for (int date = 0; date < 2; date++) {
            Page page = new Page(numbers, RunLengthEncodedBlock.create(createIntsBlock(date), numbers.getPositionCount()), labels);
            assertThat(ids(actual, page)).isEqualTo(ids(expected, page));
        }
        assertGroups(actual, expected, TYPES);
    }

    @Test
    void testLateHighCardinalityWithYield()
    {
        AtomicInteger reservations = new AtomicInteger();
        FactorizedGroupByHash actual = new FactorizedGroupByHash(TYPES, 1, COMPILER, () -> reservations.incrementAndGet() % 3 != 1);
        GroupByHash expected = generic(TYPES);
        Page first = repeatedTuple(4096);
        assertThat(ids(actual, first)).isEqualTo(ids(expected, first));
        Page distinct = distinctTuples(32768);
        Work<int[]> work = actual.getGroupIds(distinct);
        long beforeRehash = actual.getEstimatedSize();
        assertThat(work.process()).isFalse();
        assertThat(actual.getEstimatedSize()).isGreaterThan(beforeRehash);
        assertThat(finish(work)).isEqualTo(ids(expected, distinct));
        assertThat(actual.getPackedGroupCount()).isBetween(first.getPositionCount() + 1, actual.getGroupCount() - 1);
        assertThat(ids(actual, first)).isEqualTo(ids(expected, first));
        assertThat(ids(actual, distinct)).isEqualTo(ids(expected, distinct));

        long beforeOutput = actual.getEstimatedSize();
        actual.startReleasingOutput();
        assertThat(actual.getEstimatedSize()).isLessThan(beforeOutput);
        long afterIndexRelease = actual.getEstimatedSize();
        assertOutput(actual, expected, TYPES);
        assertThat(actual.getEstimatedSize()).isLessThan(afterIndexRelease / 2);
        assertThatThrownBy(() -> actual.addPage(first)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testJumboValueAndNewDateAfterFreeze()
    {
        FactorizedGroupByHash actual = new FactorizedGroupByHash(TYPES, 1, COMPILER, NOOP);
        GroupByHash expected = generic(TYPES);
        Page first = new Page(createIntsBlock(1), createIntsBlock(1), createStringsBlock("x"));
        Page second = new Page(
                createIntsBlock(2, 1, 1, 1),
                createIntsBlock(0, 2, 1, 2),
                createStringsBlock("y".repeat(1024 * 1024), "x", "x", "x"));
        assertThat(ids(actual, first)).isEqualTo(ids(expected, first));
        assertThat(ids(actual, second)).isEqualTo(ids(expected, second));
        assertThat(actual.getPackedGroupCount()).isEqualTo(1);
        GroupByHash copy = actual.copy();
        assertThat(ids(copy, second)).containsExactly(1, 2, 0, 2);
        assertGroups(copy, expected, TYPES);
    }

    @Test
    void testFinalCountWithReusedTuples()
    {
        AggregatorFactory count = new TestingFunctionResolution().getAggregateFunction("count", ImmutableList.of())
                .createAggregatorFactory(FINAL, ImmutableList.of(3), OptionalInt.empty());
        try (var executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-final-count-%s"))) {
            OperatorContext context = TestingOperatorContext.create(executor);
            InMemoryHashAggregationBuilder actual = createBuilder(context, count, false);
            InMemoryHashAggregationBuilder spillable = createBuilder(context, count, true);
            Page keys = repeatedTuple(65536);
            Page page = keys.appendColumn(RunLengthEncodedBlock.create(createLongsBlock(2L), keys.getPositionCount()));
            for (InMemoryHashAggregationBuilder builder : ImmutableList.of(actual, spillable)) {
                assertThat(builder.processPage(page).process()).isTrue();
                assertThat(builder.processPage(page.getSingleValuePage(0)).process()).isTrue();
            }
            assertThat(actual.getSizeInMemory()).isLessThan(spillable.getSizeInMemory() / 2);
            int positions = 0;
            var pages = actual.buildResult().iterator();
            while (pages.hasNext()) {
                Page output = pages.next();
                for (int position = 0; position < output.getPositionCount(); position++) {
                    assertThat(DATE.getInt(output.getBlock(1), position)).isEqualTo(positions);
                    assertThat(BIGINT.getLong(output.getBlock(3), position)).isEqualTo(positions == 0 ? 4 : 2);
                    positions++;
                }
            }
            assertThat(positions).isEqualTo(keys.getPositionCount());
        }
    }

    @Test
    void testFinalDecimalSumAcrossFallback()
    {
        TestingAggregationFunction sum = new TestingFunctionResolution().getAggregateFunction("sum", fromTypes(createDecimalType(28, 2)));
        Block states = partialSums(sum);
        AggregatorFactory finalSum = sum.createAggregatorFactory(FINAL, ImmutableList.of(3), OptionalInt.empty());
        try (var executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-final-sum-%s"))) {
            OperatorContext context = TestingOperatorContext.create(executor);
            InMemoryHashAggregationBuilder actual = createBuilder(context, finalSum, false);
            InMemoryHashAggregationBuilder expected = createBuilder(context, finalSum, true);
            Page mixed = new Page(
                    createIntsBlock(7, 7, 7, 7, 7, 7),
                    createIntsBlock(null, null, null, 0, 0, null),
                    DictionaryBlock.create(6, createStringsBlock("first description", "second description", null), new int[] {0, 1, 2, 2, 1, 0}),
                    DictionaryBlock.create(6, states, new int[] {0, 1, 2, 3, 0, 1}));
            int size = 32768;
            Page reused = repeatedTuple(size).appendColumn(DictionaryBlock.create(size, states, IntStream.range(0, size).map(i -> i % 4).toArray()));
            Page distinct = distinctTuples(size).appendColumn(DictionaryBlock.create(size, states, IntStream.range(0, size).map(i -> (i + 1) % 4).toArray()));
            // Revisit both packed and fallback groups after the dictionary freezes.
            for (Page page : ImmutableList.of(
                    mixed.getRegion(0, 3),
                    reused,
                    distinct.getRegion(0, 8191),
                    distinct.getRegion(8191, size - 8191),
                    mixed.getRegion(3, 3),
                    reused.getRegion(1, 1024),
                    distinct.getRegion(size - 1024, 1024))) {
                assertThat(actual.processPage(page).process()).isTrue();
                assertThat(expected.processPage(page).process()).isTrue();
            }
            assertThat(actual.getGroupCount()).isEqualTo(2 * size + 5);

            long beforeOutput = actual.getSizeInMemory();
            var pages = actual.buildResult().iterator();
            var expectedPages = expected.buildResult().iterator();
            long retained = actual.getSizeInMemory();
            assertThat(retained).isLessThan(beforeOutput);
            int releases = 0;
            while (expectedPages.hasNext()) {
                assertPageEquals(expected.buildTypes(), pages.next(), expectedPages.next());
                long remaining = actual.getSizeInMemory();
                assertThat(remaining).isLessThanOrEqualTo(retained);
                if (remaining < retained) {
                    releases++;
                }
                retained = remaining;
            }
            assertThat(pages.hasNext()).isFalse();
            assertThat(releases).isGreaterThan(1);
        }
    }

    private static Block partialSums(TestingAggregationFunction sum)
    {
        GroupedAggregator partial = sum.createAggregatorFactory(PARTIAL, ImmutableList.of(0), OptionalInt.empty())
                .createGroupedAggregator(new AggregationMetrics());
        partial.processPage(4, new int[] {0, 1, 2, 3, 0, 1}, new Page(createLongDecimalsBlock("12.75", "-2.50", null, "98765432109876543210.10", "-2.50", null)));
        BlockBuilder states = partial.getType().createBlockBuilder(null, 4);
        for (int group = 0; group < 4; group++) {
            partial.evaluate(group, states);
        }
        return states.build();
    }

    private static InMemoryHashAggregationBuilder createBuilder(OperatorContext context, AggregatorFactory aggregation, boolean spillable)
    {
        return new InMemoryHashAggregationBuilder(
                ImmutableList.of(aggregation),
                FINAL,
                1,
                TYPES,
                ImmutableList.of(0, 1, 2),
                spillable,
                context,
                Optional.empty(),
                COMPILER,
                NOOP,
                new AggregationMetrics());
    }

    private static Page repeatedTuple(int size)
    {
        return new Page(
                RunLengthEncodedBlock.create(createIntsBlock(7), size),
                createIntsBlock(IntStream.range(0, size).boxed().toList()),
                RunLengthEncodedBlock.create(createStringsBlock("long enough to require variable width storage"), size));
    }

    private static Page distinctTuples(int size)
    {
        return new Page(
                createIntsBlock(IntStream.range(0, size).boxed().toList()),
                RunLengthEncodedBlock.create(createIntsBlock(1), size),
                DictionaryBlock.create(size, createStringsBlock("a".repeat(512), "b".repeat(768)), IntStream.range(0, size).map(i -> i % 2).toArray()));
    }

    private static GroupByHash generic(List<Type> types)
    {
        return GroupByHash.createGroupByHash(types, true, 1, true, COMPILER, NOOP);
    }

    private static int[] ids(GroupByHash hash, Page page)
    {
        return finish(hash.getGroupIds(page));
    }

    private static int[] finish(Work<int[]> work)
    {
        int yields = 0;
        while (!work.process()) {
            assertThat(++yields).isLessThan(100);
        }
        return work.getResult();
    }

    private static void assertGroups(GroupByHash actual, GroupByHash expected, List<Type> types)
    {
        assertThat(actual.getGroupCount()).isEqualTo(expected.getGroupCount());
        for (int group = 0; group < expected.getGroupCount(); group++) {
            assertThat(actual.getRawHash(group)).isEqualTo(expected.getRawHash(group));
        }
        actual.startReleasingOutput();
        assertOutput(actual, expected, types);
    }

    private static void assertOutput(GroupByHash actual, GroupByHash expected, List<Type> types)
    {
        PageBuilder actualOutput = new PageBuilder(types);
        PageBuilder expectedOutput = new PageBuilder(types);
        for (int group = 0; group < expected.getGroupCount(); group++) {
            actual.appendValuesTo(group, actualOutput);
            expected.appendValuesTo(group, expectedOutput);
            actualOutput.declarePosition();
            expectedOutput.declarePosition();
            if (actualOutput.isFull() || group == expected.getGroupCount() - 1) {
                Page actualPage = actualOutput.build();
                Page expectedPage = expectedOutput.build();
                for (int channel = 0; channel < types.size(); channel++) {
                    assertBlockEquals(types.get(channel), actualPage.getBlock(channel), expectedPage.getBlock(channel));
                }
                actualOutput.reset();
                expectedOutput.reset();
            }
        }
    }
}
