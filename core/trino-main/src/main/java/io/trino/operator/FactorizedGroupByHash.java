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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.LongArrayBlockBuilder;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.lang.Math.min;

/**
 * Interns the non-date part of a key once across dates. The upper 31 usable bits of a
 * packed key hold the tuple id, the sign bit marks a null date, and the low 32 bits
 * hold the day number. No functional dependency between the tuple fields is assumed.
 */
public final class FactorizedGroupByHash
        implements GroupByHash
{
    private static final int INSTANCE_SIZE = instanceSize(FactorizedGroupByHash.class);
    private static final long INITIAL_DICTIONARY_BUDGET = 4 * 1024 * 1024;

    private final List<Type> types;
    private final int dateChannel;
    private final int numberChannel;
    private final int stringChannel;
    private final FlatHashStrategy originalStrategy;
    private final UpdateMemory updateMemory;
    private final int fixedBytesSaved;
    private final FlatHash packed;
    private FlatHash tuples;
    private FlatHash fallback;
    private long dictionaryBudget = INITIAL_DICTIONARY_BUDGET;
    private long currentWorkSize;
    private boolean releasing;

    private final LongArrayBlockBuilder packedValue = new LongArrayBlockBuilder(null, 1);
    private final BlockBuilder[] packedOutput = {packedValue};
    private final BlockBuilder[] tupleOutput = new BlockBuilder[2];
    private final BlockBuilder[] originalOutput = new BlockBuilder[3];

    public static boolean supports(List<Type> types)
    {
        return types.size() == 3 &&
                types.contains(DATE) &&
                (types.contains(INTEGER) || types.contains(BIGINT)) &&
                types.stream().anyMatch(VarcharType.class::isInstance);
    }

    public FactorizedGroupByHash(List<Type> types, int expectedSize, FlatHashStrategyCompiler compiler, UpdateMemory updateMemory)
    {
        checkArgument(supports(types), "Unsupported grouping types: %s", types);
        checkArgument(expectedSize > 0, "expectedSize must be greater than zero");
        this.types = ImmutableList.copyOf(types);
        this.updateMemory = updateMemory;
        dateChannel = types.indexOf(DATE);
        numberChannel = types.indexOf(types.contains(INTEGER) ? INTEGER : BIGINT);
        stringChannel = 3 - dateChannel - numberChannel;

        originalStrategy = compiler.getFlatHashStrategy(types);
        FlatHashStrategy tupleStrategy = compiler.getFlatHashStrategy(ImmutableList.of(types.get(numberChannel), types.get(stringChannel)));
        FlatHashStrategy packedStrategy = compiler.getFlatHashStrategy(ImmutableList.of(BIGINT));
        tuples = new FlatHash(tupleStrategy, false, min(expectedSize, 1024), updateMemory);
        packed = new FlatHash(packedStrategy, false, expectedSize, updateMemory);
        // The ordinary three-column table includes a cached hash and a variable-width pointer.
        fixedBytesSaved = Long.BYTES + AppendOnlyVariableWidthData.POINTER_SIZE + originalStrategy.getTotalFlatFixedLength() - packedStrategy.getTotalFlatFixedLength();
    }

    private FactorizedGroupByHash(FactorizedGroupByHash other)
    {
        types = other.types;
        dateChannel = other.dateChannel;
        numberChannel = other.numberChannel;
        stringChannel = other.stringChannel;
        originalStrategy = other.originalStrategy;
        updateMemory = other.updateMemory;
        fixedBytesSaved = other.fixedBytesSaved;
        packed = other.packed.copy();
        tuples = other.tuples.copy();
        fallback = other.fallback == null ? null : other.fallback.copy();
        dictionaryBudget = other.dictionaryBudget;
    }

    @Override
    public GroupByHash copy()
    {
        checkState(!releasing, "already releasing output");
        return new FactorizedGroupByHash(this);
    }

    @Override
    public long getEstimatedSize()
    {
        return INSTANCE_SIZE + currentWorkSize + packed.getEstimatedSize() +
                (tuples == null ? 0 : tuples.getEstimatedSize()) +
                (fallback == null ? 0 : fallback.getEstimatedSize()) +
                packedValue.getRetainedSizeInBytes() + sizeOf(packedOutput) + sizeOf(tupleOutput) + sizeOf(originalOutput);
    }

    @Override
    public int getGroupCount()
    {
        return packed.size() + (fallback == null ? 0 : fallback.size());
    }

    @Override
    public int getCapacity()
    {
        return fallback == null ? packed.getCapacity() : packed.size() + fallback.getCapacity();
    }

    @VisibleForTesting
    int getPackedGroupCount()
    {
        return packed.size();
    }

    @Override
    public Work<?> addPage(Page page)
    {
        return new GroupIdsWork(page, false);
    }

    @Override
    public Work<int[]> getGroupIds(Page page)
    {
        return new GroupIdsWork(page, true);
    }

    private final class GroupIdsWork
            implements Work<int[]>
    {
        private static final int INSTANCE_SIZE = instanceSize(GroupIdsWork.class);
        private final Block[] blocks;
        private final Block[] tuple;
        private final Block dates;
        private final int positionCount;
        private final long[] key = new long[1];
        private final Block[] packedInput = {new LongArrayBlock(1, Optional.empty(), key)};
        private final int[] groupIds;
        private int position;

        public GroupIdsWork(Page page, boolean produceIds)
        {
            checkState(!releasing, "already releasing output");
            checkArgument(page.getChannelCount() == types.size());
            blocks = new Block[] {page.getBlock(0), page.getBlock(1), page.getBlock(2)};
            tuple = new Block[] {blocks[numberChannel], blocks[stringChannel]};
            dates = blocks[dateChannel];
            positionCount = page.getPositionCount();
            groupIds = produceIds ? new int[positionCount] : null;
            currentWorkSize = INSTANCE_SIZE + page.getRetainedSizeInBytes() + sizeOf(blocks) + sizeOf(tuple) +
                    sizeOf(groupIds) + sizeOf(packedInput) + packedInput[0].getRetainedSizeInBytes();
        }

        @Override
        public boolean process()
        {
            while (position < positionCount) {
                int groupId = registerGroup();
                if (groupId < 0) {
                    return false;
                }
                if (groupIds != null) {
                    groupIds[position] = groupId;
                }
                position++;
            }
            currentWorkSize = 0;
            return true;
        }

        private int registerGroup()
        {
            int tupleId = tuples.getIfPresent(tuple, position);
            if (tupleId < 0 && fallback == null) {
                int variableBytes = originalStrategy.getTotalVariableWidth(blocks, position);
                if (tuples.estimatedSizeAfterInsert(variableBytes) > dictionaryBudget) {
                    // Freeze both tables. Existing groups keep their ids; all new groups follow them.
                    fallback = new FlatHash(originalStrategy, true, 1024, updateMemory);
                }
                else {
                    if (!tuples.ensureAvailableCapacity(1)) {
                        return -1;
                    }
                    tupleId = tuples.putIfAbsent(tuple, position);
                }
            }
            if (tupleId >= 0) {
                long date = dates.isNull(position) ? Long.MIN_VALUE : Integer.toUnsignedLong(DATE.getInt(dates, position));
                key[0] = ((long) tupleId << Integer.SIZE) | date;
                if (fallback == null) {
                    if (!packed.ensureAvailableCapacity(1)) {
                        return -1;
                    }
                    int size = packed.size();
                    int groupId = packed.putIfAbsent(packedInput, 0);
                    if (groupId == size) {
                        // Only distinct groups save space. Allow the dictionary to consume at most
                        // three quarters of those savings beyond the fixed bootstrap allowance.
                        dictionaryBudget += (fixedBytesSaved + (long) originalStrategy.getTotalVariableWidth(blocks, position)) * 3 / 4;
                    }
                    return groupId;
                }
                int groupId = packed.getIfPresent(packedInput, 0);
                if (groupId >= 0) {
                    return groupId;
                }
            }
            if (!fallback.ensureAvailableCapacity(1)) {
                return -1;
            }
            return packed.size() + fallback.putIfAbsent(blocks, position);
        }

        @Override
        public int[] getResult()
        {
            checkState(position == positionCount, "work is not finished");
            return groupIds;
        }
    }

    @Override
    public void startReleasingOutput()
    {
        packed.startReleasingOutput();
        tuples.releaseIndex();
        if (fallback != null) {
            fallback.startReleasingOutput();
        }
        releasing = true;
        if (packed.size() == 0) {
            tuples = null;
        }
    }

    @Override
    public void appendValuesTo(int groupId, PageBuilder pageBuilder)
    {
        if (groupId >= packed.size()) {
            for (int i = 0; i < originalOutput.length; i++) {
                originalOutput[i] = pageBuilder.getBlockBuilder(i);
            }
            fallback.appendTo(groupId - packed.size(), originalOutput);
            Arrays.fill(originalOutput, null);
            return;
        }
        packedValue.resetTo(0);
        packed.appendTo(groupId, packedOutput);
        long key = packedValue.buildValueBlock().getLong(0);
        if (key < 0) {
            pageBuilder.getBlockBuilder(dateChannel).appendNull();
        }
        else {
            DATE.writeInt(pageBuilder.getBlockBuilder(dateChannel), (int) key);
        }
        tupleOutput[0] = pageBuilder.getBlockBuilder(numberChannel);
        tupleOutput[1] = pageBuilder.getBlockBuilder(stringChannel);
        tuples.appendTo((int) (key >>> Integer.SIZE) & Integer.MAX_VALUE, tupleOutput);
        Arrays.fill(tupleOutput, null);
        // Tuple ids are not sequential and may recur until the very last packed group.
        if (releasing && groupId == packed.size() - 1) {
            tuples = null;
        }
    }

    @Override
    public long getRawHash(int groupId)
    {
        if (groupId >= packed.size()) {
            return fallback.hashPosition(groupId - packed.size());
        }
        PageBuilder builder = new PageBuilder(1, types);
        appendValuesTo(groupId, builder);
        Block[] blocks = new Block[types.size()];
        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = builder.getBlockBuilder(i).build();
        }
        return originalStrategy.hash(blocks, 0);
    }
}
