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
package io.trino.sql.gen.columnar;

import io.airlift.slice.Slice;
import io.airlift.slice.XxHash64;
import io.trino.operator.project.InputChannels;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import jakarta.annotation.Nullable;

import java.util.List;

import static it.unimi.dsi.fastutil.HashCommon.arraySize;

// VARCHAR equality and hashing operate on bytes, so the probe does not need a Slice per position.
final class VarcharInSetDynamicFilter
        implements ColumnarFilter
{
    private final InputChannels inputChannels;
    private final Slice[] keys;
    private final int mask;

    public VarcharInSetDynamicFilter(InputChannels inputChannels, List<Object> distinctNonNullValues)
    {
        this.inputChannels = inputChannels;
        keys = new Slice[arraySize(distinctNonNullValues.size(), 0.25f)];
        mask = keys.length - 1;
        for (Object value : distinctNonNullValues) {
            Slice key = (Slice) value;
            int slot = (int) XxHash64.hash(key) & mask;
            while (keys[slot] != null) {
                slot = (slot + 1) & mask;
            }
            keys[slot] = key;
        }
    }

    @Override
    public InputChannels getInputChannels()
    {
        return inputChannels;
    }

    @Override
    public int filterPositionsRange(ConnectorSession session, int[] outputPositions, int offset, int size, SourcePage loadedPage)
    {
        return filterPositions(outputPositions, null, offset, size, loadedPage.getBlock(0));
    }

    @Override
    public int filterPositionsList(ConnectorSession session, int[] outputPositions, int[] activePositions, int offset, int size, SourcePage loadedPage)
    {
        return filterPositions(outputPositions, activePositions, offset, size, loadedPage.getBlock(0));
    }

    private int filterPositions(int[] outputPositions, @Nullable int[] activePositions, int offset, int size, Block block)
    {
        VariableWidthBlock values = (VariableWidthBlock) block.getUnderlyingValueBlock();
        Slice bytes = values.getRawSlice();
        int[] offsets = values.getRawOffsets();
        int base = values.getRawArrayBase();
        int count = 0;
        for (int i = offset; i < offset + size; i++) {
            int position = activePositions == null ? i : activePositions[i];
            int valuePosition = block.getUnderlyingValuePosition(position);
            int index = base + valuePosition;
            if (!values.isNull(valuePosition) && contains(bytes, offsets[index], offsets[index + 1] - offsets[index])) {
                outputPositions[count++] = position;
            }
        }
        return count;
    }

    private boolean contains(Slice bytes, int offset, int length)
    {
        int slot = (int) XxHash64.hash(bytes, offset, length) & mask;
        while (keys[slot] != null) {
            Slice key = keys[slot];
            if (bytes.equals(offset, length, key, 0, key.length())) {
                return true;
            }
            slot = (slot + 1) & mask;
        }
        return false;
    }
}
