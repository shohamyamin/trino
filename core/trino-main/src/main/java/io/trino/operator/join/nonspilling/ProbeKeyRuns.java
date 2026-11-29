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
package io.trino.operator.join.nonspilling;

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.ShortArrayBlock;

import java.util.Arrays;

/**
 * Finds probe positions whose join key equals the key of the previous probe position.
 * Such positions have the same join position as their predecessor, so the hash table
 * needs to be probed only for the first position of every run of equal keys. Fact tables
 * are commonly stored clustered by the keys they are joined on (for example line items
 * by order, or sales by transaction), which makes the runs long.
 * <p>
 * Only join channels backed by plain long, int or short arrays are inspected.
 */
final class ProbeKeyRuns
{
    // Collapsing runs costs a few passes over the keys. It is not worth it unless it removes a share of the lookups.
    private static final int MIN_REPEAT_DIVISOR = 16;

    private ProbeKeyRuns() {}

    /**
     * @param positions ascending probe positions that are not null in any join channel
     * @param probePage the join channels
     * @return null when the page has no usable runs, otherwise a flag per entry of positions that is true
     *         when the key at that entry equals the key at the previous entry
     */
    static boolean[] findRepeats(int[] positions, Page probePage)
    {
        int positionCount = positions.length;
        int channelCount = probePage.getChannelCount();
        if (positionCount < 2 || channelCount == 0) {
            return null;
        }
        for (int channel = 0; channel < channelCount; channel++) {
            if (!isSupported(probePage.getBlock(channel))) {
                return null;
            }
        }

        boolean[] repeats = new boolean[positionCount];
        compareWithPrevious(positions, probePage.getBlock(0), repeats, true);
        for (int channel = 1; channel < channelCount; channel++) {
            compareWithPrevious(positions, probePage.getBlock(channel), repeats, false);
        }

        int repeatCount = 0;
        for (boolean repeat : repeats) {
            repeatCount += repeat ? 1 : 0;
        }
        if (repeatCount < positionCount / MIN_REPEAT_DIVISOR || repeatCount == 0) {
            return null;
        }
        return repeats;
    }

    /**
     * @return the entries of positions that are not repeats
     */
    static int[] firstPositions(int[] positions, boolean[] repeats)
    {
        int[] first = new int[positions.length];
        int count = 0;
        for (int i = 0; i < positions.length; i++) {
            first[count] = positions[i];
            count += repeats[i] ? 0 : 1;
        }
        return Arrays.copyOf(first, count);
    }

    /**
     * Copies the join position of the previous entry to every repeated entry.
     */
    static void fillRepeats(int[] positions, boolean[] repeats, long[] joinPositions)
    {
        for (int i = 1; i < positions.length; i++) {
            if (repeats[i]) {
                joinPositions[positions[i]] = joinPositions[positions[i - 1]];
            }
        }
    }

    private static boolean isSupported(Block block)
    {
        return block instanceof LongArrayBlock || block instanceof IntArrayBlock || block instanceof ShortArrayBlock;
    }

    private static void compareWithPrevious(int[] positions, Block block, boolean[] repeats, boolean first)
    {
        int positionCount = positions.length;
        if (block instanceof LongArrayBlock longs) {
            long[] values = longs.getRawValues();
            int offset = longs.getRawValuesOffset();
            int previous = offset + positions[0];
            for (int i = 1; i < positionCount; i++) {
                int current = offset + positions[i];
                boolean equal = values[current] == values[previous];
                repeats[i] = first ? equal : (repeats[i] & equal);
                previous = current;
            }
        }
        else if (block instanceof IntArrayBlock ints) {
            int[] values = ints.getRawValues();
            int offset = ints.getRawValuesOffset();
            int previous = offset + positions[0];
            for (int i = 1; i < positionCount; i++) {
                int current = offset + positions[i];
                boolean equal = values[current] == values[previous];
                repeats[i] = first ? equal : (repeats[i] & equal);
                previous = current;
            }
        }
        else {
            ShortArrayBlock shorts = (ShortArrayBlock) block;
            short[] values = shorts.getRawValues();
            int offset = shorts.getRawValuesOffset();
            int previous = offset + positions[0];
            for (int i = 1; i < positionCount; i++) {
                int current = offset + positions[i];
                boolean equal = values[current] == values[previous];
                repeats[i] = first ? equal : (repeats[i] & equal);
                previous = current;
            }
        }
    }
}
