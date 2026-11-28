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
import com.google.common.collect.ImmutableSet;
import io.trino.operator.SimplePagesHashStrategy;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.type.BlockTypeOperators;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.IntToLongFunction;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.operator.SyntheticAddress.decodePosition;
import static io.trino.operator.SyntheticAddress.decodeSliceIndex;
import static io.trino.operator.SyntheticAddress.encodeSyntheticAddress;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static org.assertj.core.api.Assertions.assertThat;

public class TestBigintPagesHash
{
    private static final int PAGE_POSITION_COUNT = 500;
    private static final int PAGE_COUNT = 2;
    private static final int DISTINCT_VALUES = 700;

    @Test
    public void testBigint()
    {
        testLookup(BIGINT, value -> value * 7919L - 1000);
    }

    @Test
    public void testBigintWideRange()
    {
        testLookup(BIGINT, value -> value % 3 == 0 ? Long.MIN_VALUE + value : Long.MAX_VALUE - value);
    }

    @Test
    public void testInteger()
    {
        testLookup(INTEGER, value -> value % 2 == 0 ? Integer.MIN_VALUE + value : Integer.MAX_VALUE - value);
    }

    @Test
    public void testDate()
    {
        testLookup(DATE, value -> value - 500);
    }

    private static void testLookup(Type type, IntToLongFunction keys)
    {
        ObjectArrayList<Block> channel = new ObjectArrayList<>();
        LongArrayList addresses = new LongArrayList();
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (int page = 0; page < PAGE_COUNT; page++) {
            BlockBuilder blockBuilder = type.createBlockBuilder(null, PAGE_POSITION_COUNT);
            for (int position = 0; position < PAGE_POSITION_COUNT; position++) {
                int row = page * PAGE_POSITION_COUNT + position;
                if (row % 50 == 0) {
                    blockBuilder.appendNull();
                }
                else {
                    type.writeLong(blockBuilder, keys.applyAsLong(row % DISTINCT_VALUES));
                }
                addresses.add(encodeSyntheticAddress(page, position));
            }
            Block block = blockBuilder.build();
            channel.add(block);
            pages.add(new Page(block));
        }

        SimplePagesHashStrategy pagesHashStrategy = new SimplePagesHashStrategy(
                ImmutableList.of(type),
                ImmutableList.of(0),
                ImmutableList.of(channel),
                ImmutableList.of(0),
                Optional.empty(),
                new BlockTypeOperators(new TypeOperators()));

        PositionLinks.FactoryBuilder positionLinksBuilder = ArrayPositionLinks.builder(addresses.size());
        // a small hash array, so that many keys collide
        BigintPagesHash pagesHash = new BigintPagesHash(addresses, pagesHashStrategy, positionLinksBuilder, _ -> 1024, pages.build(), 0);
        PositionLinks positionLinks = positionLinksBuilder.build().create(ImmutableList.of());

        BlockBuilder probeBuilder = type.createBlockBuilder(null, DISTINCT_VALUES + 20);
        for (int value = -10; value < DISTINCT_VALUES + 10; value++) {
            type.writeLong(probeBuilder, keys.applyAsLong(value));
        }
        Block probeBlock = probeBuilder.build();
        int probeCount = probeBlock.getPositionCount();
        int[] reversedIds = IntStream.range(0, probeCount).map(position -> probeCount - 1 - position).toArray();

        assertLookup(type, pagesHash, positionLinks, addresses, channel, probeBlock);
        assertLookup(type, pagesHash, positionLinks, addresses, channel, DictionaryBlock.create(probeCount, probeBlock, reversedIds));
        for (int position : new int[] {0, 15, probeCount - 1}) {
            assertLookup(type, pagesHash, positionLinks, addresses, channel, RunLengthEncodedBlock.create(probeBlock.getSingleValueBlock(position), 7));
        }
    }

    private static void assertLookup(Type type, BigintPagesHash pagesHash, PositionLinks positionLinks, LongArrayList addresses, List<Block> buildBlocks, Block probeBlock)
    {
        Page probePage = new Page(probeBlock);
        int probeCount = probeBlock.getPositionCount();
        int[] batchedAddressIndexes = pagesHash.getAddressIndex(IntStream.range(0, probeCount).toArray(), probePage);
        for (int probePosition = 0; probePosition < probeCount; probePosition++) {
            long value = type.getLong(probeBlock, probePosition);
            Set<Integer> expected = IntStream.range(0, addresses.size())
                    .filter(addressIndex -> {
                        long address = addresses.getLong(addressIndex);
                        Block block = buildBlocks.get(decodeSliceIndex(address));
                        int position = decodePosition(address);
                        return !block.isNull(position) && type.getLong(block, position) == value;
                    })
                    .boxed()
                    .collect(toImmutableSet());

            int addressIndex = pagesHash.getAddressIndex(probePosition, probePage);
            assertThat(batchedAddressIndexes[probePosition]).isEqualTo(addressIndex);

            ImmutableSet.Builder<Integer> actual = ImmutableSet.builder();
            for (int position = addressIndex == -1 ? -1 : positionLinks.start(addressIndex, probePosition, probePage);
                    position != -1;
                    position = positionLinks.next(position, probePosition, probePage)) {
                actual.add(position);
            }
            assertThat(actual.build()).isEqualTo(expected);
        }
    }
}
