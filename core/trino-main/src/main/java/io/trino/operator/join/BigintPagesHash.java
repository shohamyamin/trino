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
package io.trino.operator.join;

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.operator.HashArraySizeSupplier;
import io.trino.operator.PagesHashStrategy;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.ValueBlock;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;

import java.util.Arrays;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.operator.SyntheticAddress.decodePosition;
import static io.trino.operator.SyntheticAddress.decodeSliceIndex;
import static io.trino.operator.join.PagesHash.getHashPosition;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/**
 * This implementation assumes:
 * -There is only one join channel, its values are stored in a {@link LongArrayBlock}
 *  or an {@link IntArrayBlock} (e.g. bigint, integer or date), and they compare by value
 * -arrays used in the hash are always a power of 2.
 * <p>
 * When all build keys are within a range of 2^32 values (always the case for int keys),
 * each hash slot is a single long holding the key, relative to the smallest key, in the
 * upper 32 bits and the address index in the lower 32 bits. A probe then reads one array
 * element per slot instead of a slot and the key of the build row it points to, which
 * matters once the table does not fit in the CPU caches. Otherwise slots hold address
 * indexes and the keys are stored per build row.
 */
public final class BigintPagesHash
        implements PagesHash
{
    private static final int INSTANCE_SIZE = instanceSize(BigintPagesHash.class);
    private static final DataSize CACHE_SIZE = DataSize.of(128, KILOBYTE);
    private static final long EMPTY_SLOT = -1;
    private static final long MAX_PACKED_KEY_RANGE = 0xFFFF_FFFFL;
    private static final long PACKED_KEY_MASK = 0xFFFF_FFFF_0000_0000L;
    // never equal to the key half of a slot, used for probe keys outside the build key range
    private static final long NO_KEY = -1;

    private final LongArrayList addresses;
    private final List<Block> joinChannelBlocks;
    private final PagesHashStrategy pagesHashStrategy;

    private final int mask;

    // packed layout, null if the build keys do not fit in 32 bits
    private final long[] slots;
    private final long minKey;
    private final long keyRange;

    // unpacked layout, null if packed
    private final int[] keys;
    private final long[] values;

    private final long size;

    public BigintPagesHash(
            LongArrayList addresses,
            PagesHashStrategy pagesHashStrategy,
            PositionLinks.FactoryBuilder positionLinks,
            HashArraySizeSupplier hashArraySizeSupplier,
            List<Page> pages,
            int joinChannel)
    {
        this.addresses = requireNonNull(addresses, "addresses is null");
        this.pagesHashStrategy = requireNonNull(pagesHashStrategy, "pagesHashStrategy is null");
        requireNonNull(pages, "pages is null");
        ImmutableList.Builder<Block> joinChannelBlocksBuilder = ImmutableList.builder();
        for (Page page : pages) {
            joinChannelBlocksBuilder.add(page.getBlock(joinChannel));
        }
        joinChannelBlocks = joinChannelBlocksBuilder.build();

        // reserve memory for the arrays
        int hashSize = hashArraySizeSupplier.getHashArraySize(addresses.size());
        mask = hashSize - 1;

        long[] range = getKeyRange(joinChannelBlocks);
        if (isPackable(range)) {
            slots = new long[hashSize];
            Arrays.fill(slots, EMPTY_SLOT);
            minKey = range[0];
            keyRange = range[1] - range[0];
            keys = null;
            values = null;
        }
        else {
            slots = null;
            minKey = 0;
            keyRange = 0;
            keys = new int[hashSize];
            values = new long[addresses.size()];
            Arrays.fill(keys, -1);
        }

        // We will process addresses in batches, to improve spatial and temporal memory locality
        int positionsInStep = Math.min(addresses.size() + 1, (int) CACHE_SIZE.toBytes() / Integer.SIZE);
        long[] stepKeys = new long[positionsInStep];
        int[] stepHashPositions = new int[positionsInStep];

        for (int step = 0; step * positionsInStep <= addresses.size(); step++) {
            int stepBeginPosition = step * positionsInStep;
            int stepEndPosition = Math.min((step + 1) * positionsInStep, addresses.size());
            int stepSize = stepEndPosition - stepBeginPosition;

            // First read all keys and hash positions of the step, then insert them
            extractKeys(stepBeginPosition, stepSize, stepKeys, stepHashPositions);
            if (slots != null) {
                indexPagesPacked(positionLinks, stepBeginPosition, stepSize, stepKeys, stepHashPositions);
            }
            else {
                indexPages(positionLinks, stepBeginPosition, stepSize, stepKeys, stepHashPositions);
            }
        }

        size = sizeOf(addresses.elements()) + pagesHashStrategy.getSizeInBytes() +
                (slots != null ? sizeOf(slots) : sizeOf(keys) + sizeOf(values));
    }

    private void extractKeys(int stepBeginPosition, int stepSize, long[] stepKeys, int[] stepHashPositions)
    {
        for (int batchIndex = 0; batchIndex < stepSize; batchIndex++) {
            long address = addresses.getLong(batchIndex + stepBeginPosition);
            Block block = joinChannelBlocks.get(decodeSliceIndex(address));
            int blockPosition = decodePosition(address);
            if (block.isNull(blockPosition)) {
                stepHashPositions[batchIndex] = -1;
                continue;
            }
            long value = getKey(block, blockPosition);
            stepKeys[batchIndex] = value;
            stepHashPositions[batchIndex] = getHashPosition(value, mask);
        }
    }

    private void indexPagesPacked(PositionLinks.FactoryBuilder positionLinks, int stepBeginPosition, int stepSize, long[] stepKeys, int[] stepHashPositions)
    {
        for (int batchIndex = 0; batchIndex < stepSize; batchIndex++) {
            int pos = stepHashPositions[batchIndex];
            if (pos == -1) {
                continue;
            }
            int addressIndex = batchIndex + stepBeginPosition;
            long packedKey = (stepKeys[batchIndex] - minKey) << 32;

            // look for an empty slot or a slot containing this key
            long slot;
            while ((slot = slots[pos]) != EMPTY_SLOT) {
                if ((slot & PACKED_KEY_MASK) == packedKey) {
                    // found a slot for this key
                    // link the new key position to the current key position
                    addressIndex = positionLinks.link(addressIndex, (int) slot);

                    // slot updated outside of this loop
                    break;
                }
                // increment position and mask to handler wrap around
                pos = (pos + 1) & mask;
            }
            slots[pos] = packedKey | addressIndex;
        }
    }

    private void indexPages(PositionLinks.FactoryBuilder positionLinks, int stepBeginPosition, int stepSize, long[] stepKeys, int[] stepHashPositions)
    {
        for (int batchIndex = 0; batchIndex < stepSize; batchIndex++) {
            int pos = stepHashPositions[batchIndex];
            if (pos == -1) {
                continue;
            }
            insertValue(positionLinks, batchIndex + stepBeginPosition, stepKeys[batchIndex], pos);
        }
    }

    private void insertValue(PositionLinks.FactoryBuilder positionLinks, int addressIndex, long value, int pos)
    {
        // look for an empty slot or a slot containing this key
        while (keys[pos] != -1) {
            int currentKey = keys[pos];
            if (value == values[currentKey]) {
                // found a slot for this key
                // link the new key position to the current key position
                addressIndex = positionLinks.link(addressIndex, currentKey);

                // key[pos] updated outside of this loop
                break;
            }
            // increment position and mask to handler wrap around
            pos = (pos + 1) & mask;
        }

        keys[pos] = addressIndex;
        values[addressIndex] = value;
    }

    @Override
    public int getPositionCount()
    {
        return addresses.size();
    }

    @Override
    public long getInMemorySizeInBytes()
    {
        return INSTANCE_SIZE + size;
    }

    @Override
    public int getAddressIndex(int position, Page hashChannelsPage, long rawHash)
    {
        return getAddressIndex(position, hashChannelsPage);
    }

    @Override
    public int getAddressIndex(int position, Page hashChannelsPage)
    {
        long value = getKey(hashChannelsPage.getBlock(0), position);
        int pos = getHashPosition(value, mask);

        if (slots != null) {
            long packedKey = toPackedKey(value);
            long slot;
            while ((slot = slots[pos]) != EMPTY_SLOT) {
                if ((slot >>> 32) == packedKey) {
                    return (int) slot;
                }
                // increment position and mask to handler wrap around
                pos = (pos + 1) & mask;
            }
            return -1;
        }

        while (keys[pos] != -1) {
            if (value == values[keys[pos]]) {
                return keys[pos];
            }
            // increment position and mask to handler wrap around
            pos = (pos + 1) & mask;
        }
        return -1;
    }

    @Override
    public int[] getAddressIndex(int[] positions, Page hashChannelsPage, long[] rawHashes)
    {
        return getAddressIndex(positions, hashChannelsPage);
    }

    @Override
    public int[] getAddressIndex(int[] positions, Page hashChannelsPage)
    {
        checkArgument(hashChannelsPage.getChannelCount() == 1, "Multiple channel page passed to BigintPagesHash");

        int positionCount = positions.length;
        long[] incomingValues = new long[positionCount];
        int[] hashPositions = new int[positionCount];

        extractAndHashValues(positions, hashChannelsPage, positionCount, incomingValues, hashPositions);

        if (slots != null) {
            return getAddressIndexPacked(positionCount, incomingValues, hashPositions);
        }

        int[] found = new int[positionCount];
        int foundCount = 0;
        int[] result = new int[positionCount];
        Arrays.fill(result, -1);
        int[] foundKeys = new int[positionCount];

        // Search for positions in the hash array. This is the most CPU-consuming part as
        // it relies on random memory accesses
        findPositions(positionCount, hashPositions, foundKeys);
        // Found positions are put into `found` array
        for (int i = 0; i < positionCount; i++) {
            if (foundKeys[i] != -1) {
                found[foundCount++] = i;
            }
        }

        // At this step we determine if the found keys were indeed the proper ones or it is a hash collision.
        // The result array is updated for the found ones, while the collisions land into `remaining` array.
        int remainingCount = checkFoundPositions(incomingValues, found, foundCount, result, foundKeys);
        int[] remaining = found; // Rename for readability

        // At this point for any reasoable load factor of a hash array (< .75), there is no more than
        // 10 - 15% of positions left. We search for them in a sequential order and update the result array.
        findRemainingPositions(incomingValues, hashPositions, result, remaining, remainingCount);

        return result;
    }

    private int[] getAddressIndexPacked(int positionCount, long[] incomingValues, int[] hashPositions)
    {
        // Read the first slot of every position before looking at any of them,
        // so that the random memory accesses are independent of each other
        long[] firstSlots = new long[positionCount];
        for (int i = 0; i < positionCount; i++) {
            firstSlots[i] = slots[hashPositions[i]];
        }

        int[] result = new int[positionCount];
        for (int i = 0; i < positionCount; i++) {
            long packedKey = toPackedKey(incomingValues[i]);
            long slot = firstSlots[i];
            int pos = hashPositions[i];
            int addressIndex = -1;
            while (slot != EMPTY_SLOT) {
                if ((slot >>> 32) == packedKey) {
                    addressIndex = (int) slot;
                    break;
                }
                // increment position and mask to handler wrap around
                pos = (pos + 1) & mask;
                slot = slots[pos];
            }
            result[i] = addressIndex;
        }
        return result;
    }

    private long toPackedKey(long value)
    {
        long packedKey = value - minKey;
        return Long.compareUnsigned(packedKey, keyRange) <= 0 ? packedKey : NO_KEY;
    }

    private void findRemainingPositions(long[] incomingValues, int[] hashPositions, int[] result, int[] remaining, int remainingCount)
    {
        for (int i = 0; i < remainingCount; i++) {
            int index = remaining[i];
            int position = (hashPositions[index] + 1) & mask; // hashPositions[index] position has already been checked

            while (keys[position] != -1) {
                if (values[keys[position]] == incomingValues[index]) {
                    result[index] = keys[position];
                    break;
                }
                // increment position and mask to handler wrap around
                position = (position + 1) & mask;
            }
        }
    }

    private int checkFoundPositions(long[] incomingValues, int[] found, int foundCount, int[] result, int[] foundKeys)
    {
        int[] remaining = found; // Rename for readability
        int remainingCount = 0;
        for (int i = 0; i < foundCount; i++) {
            int index = found[i];
            if (values[foundKeys[index]] == incomingValues[index]) {
                result[index] = foundKeys[index];
            }
            else {
                remaining[remainingCount++] = index;
            }
        }
        return remainingCount;
    }

    private void findPositions(int positionCount, int[] hashPositions, int[] foundKeys)
    {
        for (int i = 0; i < positionCount; i++) {
            foundKeys[i] = keys[hashPositions[i]];
        }
    }

    private void extractAndHashValues(int[] positions, Page hashChannelsPage, int positionCount, long[] incomingValues, int[] hashPositions)
    {
        Block block = hashChannelsPage.getBlock(0);
        if (block instanceof LongArrayBlock longArrayBlock) {
            for (int i = 0; i < positionCount; i++) {
                incomingValues[i] = longArrayBlock.getLong(positions[i]);
            }
        }
        else if (block instanceof IntArrayBlock intArrayBlock) {
            for (int i = 0; i < positionCount; i++) {
                incomingValues[i] = intArrayBlock.getInt(positions[i]);
            }
        }
        else {
            for (int i = 0; i < positionCount; i++) {
                incomingValues[i] = getKey(block, positions[i]);
            }
        }
        for (int i = 0; i < positionCount; i++) {
            hashPositions[i] = getHashPosition(incomingValues[i], mask);
        }
    }

    private static long getKey(Block block, int position)
    {
        ValueBlock valueBlock = block.getUnderlyingValueBlock();
        int valuePosition = block.getUnderlyingValuePosition(position);
        if (valueBlock instanceof IntArrayBlock intArrayBlock) {
            return intArrayBlock.getInt(valuePosition);
        }
        return ((LongArrayBlock) valueBlock).getLong(valuePosition);
    }

    @Override
    public void appendTo(long position, PageBuilder pageBuilder, int outputChannelOffset)
    {
        long pageAddress = addresses.getLong(toIntExact(position));
        int blockIndex = decodeSliceIndex(pageAddress);
        int blockPosition = decodePosition(pageAddress);

        pagesHashStrategy.appendTo(blockIndex, blockPosition, pageBuilder, outputChannelOffset);
    }

    @Override
    public void appendTo(long[] positions, int offset, int length, PageBuilder pageBuilder, int outputChannelOffset, int[] appendedRows)
    {
        int[] blockIndexes = new int[length];
        int[] blockPositions = new int[length];
        for (int i = 0; i < length; i++) {
            long pageAddress = addresses.getLong(toIntExact(positions[offset + i]));
            blockIndexes[i] = decodeSliceIndex(pageAddress);
            blockPositions[i] = decodePosition(pageAddress);
        }

        int[] strategyAppendedRows = new int[length];
        pagesHashStrategy.appendTo(blockIndexes, blockPositions, length, pageBuilder, outputChannelOffset, strategyAppendedRows);
        for (int i = 0; i < length; i++) {
            appendedRows[offset + i] = offset + strategyAppendedRows[i];
        }
    }

    public static long getEstimatedRetainedSizeInBytes(
            int positionCount,
            HashArraySizeSupplier hashArraySizeSupplier,
            LongArrayList addresses,
            List<ObjectArrayList<Block>> channels,
            long blocksSizeInBytes,
            int joinChannel)
    {
        int hashSize = hashArraySizeSupplier.getHashArraySize(positionCount);
        long hashSizeInBytes;
        if (isPackable(getKeyRange(channels.get(joinChannel)))) {
            hashSizeInBytes = sizeOfLongArray(hashSize);
        }
        else {
            hashSizeInBytes = sizeOfIntArray(hashSize) + sizeOfLongArray(positionCount);
        }
        return sizeOf(addresses.elements()) +
                sizeOf(channels.get(0).elements()) * channels.size() +
                blocksSizeInBytes +
                hashSizeInBytes;
    }

    /**
     * Returns the smallest and the largest build key, or [0, 0] if there are no keys.
     * The class is isolated per join, so this does not use a nested record.
     */
    private static long[] getKeyRange(List<Block> blocks)
    {
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        for (Block block : blocks) {
            if (block.getUnderlyingValueBlock() instanceof IntArrayBlock) {
                // any range of int keys fits
                return new long[] {Integer.MIN_VALUE, Integer.MAX_VALUE};
            }
            int positionCount = block.getPositionCount();
            boolean mayHaveNull = block.mayHaveNull();
            for (int position = 0; position < positionCount; position++) {
                if (mayHaveNull && block.isNull(position)) {
                    continue;
                }
                long value = getKey(block, position);
                min = Math.min(min, value);
                max = Math.max(max, value);
            }
        }
        if (min > max) {
            return new long[] {0, 0};
        }
        return new long[] {min, max};
    }

    private static boolean isPackable(long[] keyRange)
    {
        // the difference may overflow a signed long but is exact when read as unsigned
        return Long.compareUnsigned(keyRange[1] - keyRange[0], MAX_PACKED_KEY_RANGE) <= 0;
    }
}
