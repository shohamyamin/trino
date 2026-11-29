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
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.Random;

import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;

class TestProbeKeyRuns
{
    @Test
    void testRunsInLongKeys()
    {
        long[] keys = {5, 5, 5, 7, 7, 5, 9, 9, 9, 9};
        Page page = new Page(new LongArrayBlock(keys.length, Optional.empty(), keys));
        int[] positions = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};

        boolean[] repeats = ProbeKeyRuns.findRepeats(positions, page);

        assertThat(repeats).containsExactly(false, true, true, false, true, false, false, true, true, true);
        assertThat(ProbeKeyRuns.firstPositions(positions, repeats)).containsExactly(0, 3, 5, 6);

        long[] joinPositions = new long[keys.length];
        for (int position : ProbeKeyRuns.firstPositions(positions, repeats)) {
            joinPositions[position] = keys[position] * 10;
        }
        ProbeKeyRuns.fillRepeats(positions, repeats, joinPositions);
        for (int i = 0; i < keys.length; i++) {
            assertThat(joinPositions[i]).isEqualTo(keys[i] * 10);
        }
    }

    @Test
    void testSkippedPositionsAreNotCompared()
    {
        // positions 2 and 3 are not joinable (null) and are not listed, so 1 and 4 are adjacent entries
        long[] keys = {1, 8, 100, 200, 8, 8};
        Page page = new Page(new LongArrayBlock(keys.length, Optional.empty(), keys));
        int[] positions = {0, 1, 4, 5};

        boolean[] repeats = ProbeKeyRuns.findRepeats(positions, page);

        assertThat(repeats).containsExactly(false, false, true, true);
        assertThat(ProbeKeyRuns.firstPositions(positions, repeats)).containsExactly(0, 1);
    }

    @Test
    void testMultipleChannelsMustAllMatch()
    {
        long[] first = {1, 1, 1, 1, 2, 2};
        int[] second = {10, 10, 11, 11, 11, 11};
        short[] third = {0, 0, 0, 1, 1, 1};
        Page page = new Page(
                new LongArrayBlock(6, Optional.empty(), first),
                new IntArrayBlock(6, Optional.empty(), second),
                new ShortArrayBlock(6, Optional.empty(), third));
        int[] positions = {0, 1, 2, 3, 4, 5};

        assertThat(ProbeKeyRuns.findRepeats(positions, page)).containsExactly(false, true, false, false, false, true);
    }

    @Test
    void testBlockOffsetIsRespected()
    {
        long[] keys = {0, 0, 4, 4, 4, 6};
        Block region = new LongArrayBlock(keys.length, Optional.empty(), keys).getRegion(2, 4);
        assertThat(region).isInstanceOf(LongArrayBlock.class);
        Page page = new Page(region);

        assertThat(ProbeKeyRuns.findRepeats(new int[] {0, 1, 2, 3}, page)).containsExactly(false, true, true, false);
    }

    @Test
    void testNoUsefulRunsReturnsNull()
    {
        long[] keys = new long[1000];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = i;
        }
        int[] positions = new int[keys.length];
        for (int i = 0; i < positions.length; i++) {
            positions[i] = i;
        }

        assertThat(ProbeKeyRuns.findRepeats(positions, new Page(new LongArrayBlock(keys.length, Optional.empty(), keys)))).isNull();
    }

    @Test
    void testUnsupportedBlocksReturnNull()
    {
        Page page = new Page(RunLengthEncodedBlock.create(BIGINT, 1L, 4));
        assertThat(ProbeKeyRuns.findRepeats(new int[] {0, 1, 2, 3}, page)).isNull();
    }

    @Test
    void testRandomKeysMatchReferenceLookup()
    {
        Random random = new Random(42);
        for (int iteration = 0; iteration < 200; iteration++) {
            int positionCount = 2 + random.nextInt(300);
            long[] keys = new long[positionCount];
            int[] other = new int[positionCount];
            int runLength = 1 + random.nextInt(6);
            for (int i = 0; i < positionCount; i++) {
                if (i % runLength != 0 && random.nextInt(10) != 0) {
                    keys[i] = keys[i - 1];
                    other[i] = other[i - 1];
                }
                else {
                    keys[i] = random.nextInt(5);
                    other[i] = random.nextInt(2);
                }
            }
            Page page = new Page(new LongArrayBlock(positionCount, Optional.empty(), keys), new IntArrayBlock(positionCount, Optional.empty(), other));

            int[] positions = random.nextBoolean() ? identity(positionCount) : everyOther(positionCount);
            boolean[] repeats = ProbeKeyRuns.findRepeats(positions, page);
            if (repeats == null) {
                continue;
            }

            // a reference lookup is a function of the key only
            long[] joinPositions = new long[positionCount];
            for (int position : ProbeKeyRuns.firstPositions(positions, repeats)) {
                joinPositions[position] = reference(keys[position], other[position]);
            }
            ProbeKeyRuns.fillRepeats(positions, repeats, joinPositions);
            for (int position : positions) {
                assertThat(joinPositions[position]).isEqualTo(reference(keys[position], other[position]));
            }
        }
    }

    private static long reference(long key, int other)
    {
        return key * 31 + other;
    }

    private static int[] identity(int count)
    {
        int[] positions = new int[count];
        for (int i = 0; i < count; i++) {
            positions[i] = i;
        }
        return positions;
    }

    private static int[] everyOther(int count)
    {
        int[] positions = new int[(count + 1) / 2];
        for (int i = 0; i < positions.length; i++) {
            positions[i] = i * 2;
        }
        return positions;
    }
}
