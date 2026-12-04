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
package io.trino.operator.aggregation.state;

import io.trino.operator.aggregation.state.LongDecimalWithOverflowStateFactory.GroupedLongDecimalWithOverflowState;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import org.junit.jupiter.api.Test;

import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

public class TestLongDecimalWithOverflowStateSerializer
{
    private static final LongDecimalWithOverflowStateFactory STATE_FACTORY = new LongDecimalWithOverflowStateFactory();

    @Test
    public void testSerde()
    {
        testSerde(3, 0, 0, 1);
        testSerde(3, 5, 0, 2);
        testSerde(3, 5, 7, 3);
        testSerde(3, 0, 7, 3);
        testSerde(0, 0, 0, 1);
        testSerde(0, 5, 0, 2);
        testSerde(0, 5, 7, 3);
        testSerde(0, 0, 7, 3);
    }

    private void testSerde(long low, long high, long overflow, int expectedLength)
    {
        testSerde(low, high, overflow, expectedLength, Function.identity());
    }

    private void testSerde(long low, long high, long overflow, int expectedLength, Function<Block, Block> serializedModification)
    {
        LongDecimalWithOverflowState state = STATE_FACTORY.createSingleState();
        state.getDecimalArray()[0] = high;
        state.getDecimalArray()[1] = low;
        state.setOverflow(overflow);
        state.setNotNull();

        LongDecimalWithOverflowState outState = roundTrip(state, expectedLength, serializedModification);

        assertThat(outState.isNotNull()).isTrue();
        assertThat(outState.getDecimalArray()[0]).isEqualTo(high);
        assertThat(outState.getDecimalArray()[1]).isEqualTo(low);
        assertThat(outState.getOverflow()).isEqualTo(overflow);
    }

    @Test
    public void testNullSerde()
    {
        // state is created null
        LongDecimalWithOverflowState state = STATE_FACTORY.createSingleState();

        LongDecimalWithOverflowState outState = roundTrip(state, 0);

        assertThat(outState.isNotNull()).isFalse();
    }

    @Test
    public void testSerializingMultipleGroups()
    {
        GroupedLongDecimalWithOverflowState state = new GroupedLongDecimalWithOverflowState();
        state.ensureCapacity(3);
        state.setGroupId(0);
        state.setNotNull();
        state.getDecimalArray()[state.getDecimalArrayOffset()] = -1;
        state.getDecimalArray()[state.getDecimalArrayOffset() + 1] = -7;
        state.setOverflow(-2);
        state.setGroupId(2);
        state.setNotNull();
        state.getDecimalArray()[state.getDecimalArrayOffset() + 1] = 17;

        LongDecimalWithOverflowStateSerializer serializer = new LongDecimalWithOverflowStateSerializer();
        VariableWidthBlockBuilder out = new VariableWidthBlockBuilder(null, 3, 0);
        long initialSize = state.getEstimatedSize();
        state.setGroupId(0);
        serializer.serialize(state, out);
        long retainedSize = state.getEstimatedSize();
        assertThat(retainedSize).isGreaterThan(initialSize);
        state.setGroupId(1);
        serializer.serialize(state, out);
        state.setGroupId(2);
        serializer.serialize(state, out);
        assertThat(state.getEstimatedSize()).isEqualTo(retainedSize);

        VariableWidthBlock block = out.buildValueBlock();
        assertThat(block.getSliceLength(0)).isEqualTo(3 * Long.BYTES);
        assertThat(block.getSlice(0).getLong(0)).isEqualTo(-7);
        assertThat(block.getSlice(0).getLong(Long.BYTES)).isEqualTo(-1);
        assertThat(block.getSlice(0).getLong(2 * Long.BYTES)).isEqualTo(-2);
        assertThat(block.isNull(1)).isTrue();
        assertThat(block.getSliceLength(2)).isEqualTo(Long.BYTES);
        assertThat(block.getSlice(2).getLong(0)).isEqualTo(17);
    }

    @Test
    public void testDictionaryDeserialization()
    {
        testSerde(3, 0, 0, 1, block -> DictionaryBlock.create(2, block, new int[] {0, 0}));
    }

    @Test
    public void testRleDeserialization()
    {
        testSerde(3, 0, 0, 1, block -> RunLengthEncodedBlock.create(block, 2));
    }

    private LongDecimalWithOverflowState roundTrip(LongDecimalWithOverflowState state, int expectedLength)
    {
        return roundTrip(state, expectedLength, Function.identity());
    }

    private LongDecimalWithOverflowState roundTrip(LongDecimalWithOverflowState state, int expectedLength, Function<Block, Block> serializedModification)
    {
        LongDecimalWithOverflowStateSerializer serializer = new LongDecimalWithOverflowStateSerializer();
        VariableWidthBlockBuilder out = new VariableWidthBlockBuilder(null, 1, 0);

        serializer.serialize(state, out);

        VariableWidthBlock serialized = out.buildValueBlock();
        assertThat(serialized.getSliceLength(0)).isEqualTo(expectedLength * Long.BYTES);
        LongDecimalWithOverflowState outState = STATE_FACTORY.createSingleState();
        serializer.deserialize(serializedModification.apply(serialized), 0, outState);
        return outState;
    }
}
