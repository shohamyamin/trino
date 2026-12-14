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
package io.trino.operator.aggregation.builder;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.trino.array.IntBigArray;
import io.trino.array.LongBigArray;
import io.trino.operator.AggregationMetrics;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.GroupByHash;
import io.trino.operator.MeasuredGroupByHashWork;
import io.trino.operator.OperatorContext;
import io.trino.operator.TransformWork;
import io.trino.operator.UpdateMemory;
import io.trino.operator.Work;
import io.trino.operator.WorkProcessor;
import io.trino.operator.WorkProcessor.ProcessState;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.GroupedAggregator;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.AggregationNode.Step;
import it.unimi.dsi.fastutil.ints.AbstractIntIterator;
import it.unimi.dsi.fastutil.ints.IntIterator;
import it.unimi.dsi.fastutil.ints.IntIterators;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.operator.GroupByHash.createGroupByHash;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.Objects.requireNonNull;

public class InMemoryHashAggregationBuilder
        implements HashAggregationBuilder
{
    private final int[] groupByChannels;
    private final GroupByHash groupByHash;
    private final List<Type> groupByOutputTypes;
    private final List<GroupedAggregator> groupedAggregators;
    private final boolean partial;
    private final OptionalLong maxPartialMemory;
    private final UpdateMemory updateMemory;
    private final AggregationMetrics aggregationMetrics;
    private final MixedDistinctGroups mixedDistinctGroups;

    private boolean full;

    public InMemoryHashAggregationBuilder(
            List<AggregatorFactory> aggregatorFactories,
            Step step,
            int expectedGroups,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            boolean spillable,
            OperatorContext operatorContext,
            Optional<DataSize> maxPartialMemory,
            FlatHashStrategyCompiler hashStrategyCompiler,
            UpdateMemory updateMemory,
            AggregationMetrics aggregationMetrics)
    {
        this(aggregatorFactories,
                step,
                expectedGroups,
                groupByTypes,
                groupByChannels,
                spillable,
                operatorContext,
                maxPartialMemory,
                Optional.empty(),
                OptionalInt.empty(),
                hashStrategyCompiler,
                updateMemory,
                aggregationMetrics);
    }

    public InMemoryHashAggregationBuilder(
            List<AggregatorFactory> aggregatorFactories,
            Step step,
            int expectedGroups,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            boolean spillable,
            OperatorContext operatorContext,
            Optional<DataSize> maxPartialMemory,
            Optional<Integer> unspillIntermediateChannelOffset,
            OptionalInt mixedDistinctGroupIdChannel,
            FlatHashStrategyCompiler hashStrategyCompiler,
            UpdateMemory updateMemory,
            AggregationMetrics aggregationMetrics)
    {
        this.groupByOutputTypes = ImmutableList.copyOf(groupByTypes);
        this.groupByChannels = Ints.toArray(groupByChannels);

        this.groupByHash = createGroupByHash(
                operatorContext.getSession(),
                groupByTypes,
                spillable,
                expectedGroups,
                hashStrategyCompiler,
                updateMemory);
        this.partial = step.isOutputPartial();
        this.maxPartialMemory = maxPartialMemory.map(dataSize -> OptionalLong.of(dataSize.toBytes())).orElseGet(OptionalLong::empty);
        this.updateMemory = requireNonNull(updateMemory, "updateMemory is null");

        // wrapper each function with an aggregator
        requireNonNull(aggregatorFactories, "aggregatorFactories is null");
        ImmutableList.Builder<GroupedAggregator> builder = ImmutableList.builderWithExpectedSize(aggregatorFactories.size());
        for (int i = 0; i < aggregatorFactories.size(); i++) {
            AggregatorFactory accumulatorFactory = aggregatorFactories.get(i);
            if (unspillIntermediateChannelOffset.isPresent()) {
                builder.add(accumulatorFactory.createUnspillGroupedAggregator(step, unspillIntermediateChannelOffset.get() + i, aggregationMetrics));
            }
            else {
                builder.add(accumulatorFactory.createGroupedAggregator(aggregationMetrics));
            }
        }
        groupedAggregators = builder.build();
        if (mixedDistinctGroupIdChannel.isPresent()) {
            mixedDistinctGroups = new MixedDistinctGroups(mixedDistinctGroupIdChannel.orElseThrow());
            // There may be no input for the ordinary aggregates, even on a non-empty partition.
            for (GroupedAggregator aggregator : groupedAggregators) {
                aggregator.setGroupCount(1);
            }
        }
        else {
            mixedDistinctGroups = null;
        }
        this.aggregationMetrics = requireNonNull(aggregationMetrics, "aggregationMetrics is null");
    }

    @Override
    public void close() {}

    @Override
    public Work<?> processPage(Page page)
    {
        if (groupedAggregators.isEmpty() || (mixedDistinctGroups != null && mixedDistinctGroups.isDistinctOnly(page))) {
            return new MeasuredGroupByHashWork<>(groupByHash.addPage(page.getColumns(groupByChannels)), aggregationMetrics);
        }
        return new TransformWork<>(
                new MeasuredGroupByHashWork<>(groupByHash.getGroupIds(page.getColumns(groupByChannels)), aggregationMetrics),
                groupByIdBlock -> {
                    processAggregations(page, groupByIdBlock);
                    // we do not need any output from TransformWork for this case
                    return null;
                });
    }

    private void processAggregations(Page page, int[] groupIds)
    {
        int groupCount = groupByHash.getGroupCount();
        if (mixedDistinctGroups != null) {
            page = mixedDistinctGroups.selectAndRemap(page, groupIds);
            if (page.getPositionCount() == 0) {
                return;
            }
            groupCount = mixedDistinctGroups.groupCount;
        }
        for (GroupedAggregator aggregator : groupedAggregators) {
            aggregator.processPage(groupCount, groupIds, page);
        }
    }

    @Override
    public void updateMemory()
    {
        updateMemory.update();
    }

    @Override
    public boolean isFull()
    {
        return full;
    }

    @Override
    public ListenableFuture<Void> startMemoryRevoke()
    {
        throw new UnsupportedOperationException("startMemoryRevoke not supported for InMemoryHashAggregationBuilder");
    }

    @Override
    public void finishMemoryRevoke()
    {
        throw new UnsupportedOperationException("finishMemoryRevoke not supported for InMemoryHashAggregationBuilder");
    }

    public long getSizeInMemory()
    {
        long sizeInMemory = groupByHash.getEstimatedSize();
        if (mixedDistinctGroups != null) {
            sizeInMemory += mixedDistinctGroups.getRetainedSizeInBytes();
        }
        for (GroupedAggregator groupedAggregator : groupedAggregators) {
            sizeInMemory += groupedAggregator.getEstimatedSize();
        }

        updateIsFull(sizeInMemory);
        return sizeInMemory;
    }

    private void updateIsFull(long sizeInMemory)
    {
        if (!partial || maxPartialMemory.isEmpty()) {
            return;
        }

        full = sizeInMemory > maxPartialMemory.orElseThrow();
    }

    /**
     * building hash sorted results requires memory for sorting group IDs.
     * This method returns size of that memory requirement.
     */
    public long getGroupIdsSortingSize()
    {
        return getGroupCount() * Integer.BYTES;
    }

    public void setSpillOutput()
    {
        for (GroupedAggregator groupedAggregator : groupedAggregators) {
            groupedAggregator.setSpillOutput();
        }
    }

    public int getKeyChannels()
    {
        return groupByChannels.length;
    }

    public long getGroupCount()
    {
        return groupByHash.getGroupCount();
    }

    @Override
    public WorkProcessor<Page> buildResult()
    {
        groupByHash.startReleasingOutput();
        for (GroupedAggregator groupedAggregator : groupedAggregators) {
            groupedAggregator.prepareFinal(updateMemory);
        }
        // Always update the current memory usage after calling GroupedAggregator#prepareFinal(), since it can increase
        // memory consumption significantly in some situations. This also captures any memory usage reduction the
        // groupByHash may have initiated for releasing output
        updateMemory();
        // Only incrementally release memory while producing output for final aggregations, since partial aggregations
        // have a fixed memory limit and can be expected to fully flush and release their output quickly
        boolean releaseMemoryOnOutput = !partial;
        return buildResult(consecutiveGroupIds(), new PageBuilder(buildTypes()), false, releaseMemoryOnOutput);
    }

    public WorkProcessor<Page> buildSpillResult()
    {
        return buildResult(hashSortedGroupIds(), new PageBuilder(buildSpillTypes()), true, false);
    }

    public List<Type> buildSpillTypes()
    {
        ArrayList<Type> types = new ArrayList<>(groupByOutputTypes);
        for (GroupedAggregator groupedAggregator : groupedAggregators) {
            types.add(groupedAggregator.getSpillType());
        }
        // raw hash
        types.add(BIGINT);
        return types;
    }

    @VisibleForTesting
    public int getCapacity()
    {
        return groupByHash.getCapacity();
    }

    private WorkProcessor<Page> buildResult(IntIterator groupIds, PageBuilder pageBuilder, boolean appendRawHash, boolean releaseMemoryOnOutput)
    {
        int rawHashIndex = groupByChannels.length + groupedAggregators.size();
        return WorkProcessor.create(() -> {
            if (!groupIds.hasNext()) {
                return ProcessState.finished();
            }

            pageBuilder.reset();

            while (!pageBuilder.isFull() && groupIds.hasNext()) {
                int groupId = groupIds.nextInt();

                groupByHash.appendValuesTo(groupId, pageBuilder);

                pageBuilder.declarePosition();
                int stateId = mixedDistinctGroups == null ? groupId : mixedDistinctGroups.stateId(groupId);
                for (int i = 0; i < groupedAggregators.size(); i++) {
                    GroupedAggregator groupedAggregator = groupedAggregators.get(i);
                    BlockBuilder output = pageBuilder.getBlockBuilder(groupByChannels.length + i);
                    groupedAggregator.evaluate(stateId, output);
                }

                if (appendRawHash) {
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(rawHashIndex), groupByHash.getRawHash(groupId));
                }
            }

            // Update memory usage after producing each page of output
            if (releaseMemoryOnOutput) {
                updateMemory();
            }

            return ProcessState.ofResult(pageBuilder.build());
        });
    }

    public List<Type> buildTypes()
    {
        ArrayList<Type> types = new ArrayList<>(groupByOutputTypes);
        for (GroupedAggregator groupedAggregator : groupedAggregators) {
            types.add(groupedAggregator.getType());
        }
        return types;
    }

    private IntIterator consecutiveGroupIds()
    {
        return IntIterators.fromTo(0, groupByHash.getGroupCount());
    }

    private IntIterator hashSortedGroupIds()
    {
        IntBigArray groupIds = new IntBigArray();
        groupIds.ensureCapacity(groupByHash.getGroupCount());
        for (int i = 0; i < groupByHash.getGroupCount(); i++) {
            groupIds.set(i, i);
        }

        groupIds.sort(0, groupByHash.getGroupCount(), (leftGroupId, rightGroupId) ->
                Long.compare(groupByHash.getRawHash(leftGroupId), groupByHash.getRawHash(rightGroupId)));

        return new AbstractIntIterator()
        {
            private final int totalPositions = groupByHash.getGroupCount();
            private int position;

            @Override
            public boolean hasNext()
            {
                return position < totalPositions;
            }

            @Override
            public int nextInt()
            {
                return groupIds.get(position++);
            }
        };
    }

    public static List<Type> toTypes(List<? extends Type> groupByType, List<AggregatorFactory> factories)
    {
        ImmutableList.Builder<Type> types = ImmutableList.builderWithExpectedSize(groupByType.size() + factories.size());
        types.addAll(groupByType);
        for (AggregatorFactory factory : factories) {
            types.add(factory.getOutputType());
        }
        return types.build();
    }

    private static final class MixedDistinctGroups
    {
        private static final int INSTANCE_SIZE = instanceSize(MixedDistinctGroups.class);

        private final int channel;
        // GroupByHash assigns new IDs in input order. Each word stores a bitmap of 32 ordinary
        // groups in its low half and the first dense state ID for that bitmap in its high half.
        private final LongBigArray groups = new LongBigArray();
        private int lastOrdinaryGroup = -1;
        // Slot zero is never updated. Every distinct-only group evaluates this empty state.
        private int groupCount = 1;

        public MixedDistinctGroups(int channel)
        {
            this.channel = channel;
        }

        public long getRetainedSizeInBytes()
        {
            return INSTANCE_SIZE + groups.sizeOf();
        }

        public boolean isDistinctOnly(Page page)
        {
            Block block = page.getBlock(channel);
            return page.getPositionCount() == 0 || (block instanceof RunLengthEncodedBlock && !isOrdinary(block, 0));
        }

        private static boolean isOrdinary(Block block, int position)
        {
            return !block.isNull(position) && BIGINT.getLong(block, position) == 0;
        }

        public Page selectAndRemap(Page page, int[] groupIds)
        {
            Block block = page.getBlock(channel);
            if (block instanceof RunLengthEncodedBlock) {
                for (int position = 0; position < page.getPositionCount(); position++) {
                    groupIds[position] = register(groupIds[position]);
                }
                return page;
            }

            // Exchanges can mix lanes, or produce pages with no ordinary rows at all.
            int[] positions = null;
            int selected = 0;
            for (int position = 0; position < page.getPositionCount(); position++) {
                if (isOrdinary(block, position)) {
                    if (positions == null) {
                        positions = new int[page.getPositionCount()];
                    }
                    positions[selected] = position;
                    groupIds[selected] = register(groupIds[position]);
                    selected++;
                }
            }
            if (positions == null) {
                return new Page(0);
            }
            return selected == page.getPositionCount() ? page : page.getPositions(positions, 0, selected);
        }

        private int register(int groupId)
        {
            if (groupId <= lastOrdinaryGroup) {
                return stateId(groupId);
            }
            lastOrdinaryGroup = groupId;
            int index = groupId / Integer.SIZE;
            groups.ensureCapacity(index + 1);
            long word = groups.get(index);
            if (word == 0) {
                word = (long) groupCount << Integer.SIZE;
            }
            groups.set(index, word | (1L << (groupId % Integer.SIZE)));
            return groupCount++;
        }

        public int stateId(int groupId)
        {
            if (groupId > lastOrdinaryGroup) {
                return 0;
            }
            long word = groups.get(groupId / Integer.SIZE);
            long bit = 1L << (groupId % Integer.SIZE);
            if ((word & bit) == 0) {
                return 0;
            }
            return (int) (word >>> Integer.SIZE) + Long.bitCount(word & (bit - 1));
        }
    }
}
