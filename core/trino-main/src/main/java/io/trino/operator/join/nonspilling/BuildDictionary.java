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

import io.trino.operator.FlatHash;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.PagesIndex;
import io.trino.operator.UpdateMemory;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.lang.Math.toIntExact;

final class BuildDictionary
{
    private static final int INSTANCE_SIZE = instanceSize(BuildDictionary.class);
    private static final int MAX_TUPLES = 4096;
    private static final int MAX_DICTIONARY_BYTES = 256 * 1024;
    private static final int MAX_BUILD_ROWS = 1 << 20;

    private final Page values;
    private final int[] ids;
    private final int[] rowSizes;

    private BuildDictionary(Page values, int[] ids, int[] rowSizes)
    {
        this.values = values;
        this.ids = ids;
        this.rowSizes = rowSizes;
    }

    public static long estimatedBuildBytes(int positions)
    {
        // Position map plus the temporary flat hash, its variable-width chunks and the output builders.
        return (long) positions * Integer.BYTES + 4 * 1024 * 1024;
    }

    public static Optional<BuildDictionary> create(PagesIndex index, List<Integer> channels, FlatHashStrategyCompiler compiler)
    {
        if (index.getPositionCount() == 0 || index.getPositionCount() > MAX_BUILD_ROWS || channels.isEmpty() || channels.size() > 8) {
            return Optional.empty();
        }
        List<Type> types = channels.stream().map(index.getTypes()::get).toList();
        if (types.stream().anyMatch(type -> type != INTEGER && !(type instanceof VarcharType))) {
            return Optional.empty();
        }

        FlatHash tuples = new FlatHash(compiler.getFlatHashStrategy(types), false, MAX_TUPLES, UpdateMemory.NOOP);
        int[] ids = new int[index.getPositionCount()];
        int[] rowSizes = new int[MAX_TUPLES];
        PageBuilder values = new PageBuilder(types);
        BlockBuilder[] builders = new BlockBuilder[channels.size()];
        for (int i = 0; i < builders.length; i++) {
            builders[i] = values.getBlockBuilder(i);
        }

        // A non-spilling hash build never sorts its index: page order is join-position order.
        int nextPosition = 0;
        Iterator<Page> pages = index.getPages();
        while (pages.hasNext()) {
            Page page = pages.next();
            Block[] blocks = channels.stream().map(page::getBlock).toArray(Block[]::new);
            for (int position = 0; position < page.getPositionCount(); position++) {
                long rowBytes = 0;
                for (Block block : blocks) {
                    rowBytes += block.getEstimatedDataSizeForStats(position);
                    if (rowBytes > 16 * 1024) {
                        return Optional.empty();
                    }
                }
                int id = tuples.putIfAbsent(blocks, position);
                if (id == values.getPositionCount()) {
                    if (id >= MAX_TUPLES) {
                        return Optional.empty();
                    }
                    long previousSize = values.getSizeInBytes();
                    tuples.appendTo(id, builders);
                    values.declarePosition();
                    if (values.getSizeInBytes() > MAX_DICTIONARY_BYTES) {
                        return Optional.empty();
                    }
                    rowSizes[id] = toIntExact(values.getSizeInBytes() - previousSize);
                }
                ids[nextPosition++] = id;
            }
        }
        // Keep even an all-null column aligned with the rest of its tuple.
        Page dictionary = new Page(Arrays.stream(builders).map(BlockBuilder::buildValueBlock).toArray(Block[]::new));
        return Optional.of(new BuildDictionary(dictionary, ids, Arrays.copyOf(rowSizes, tuples.size())));
    }

    public int id(long joinPosition)
    {
        return ids[toIntExact(joinPosition)];
    }

    public int rowSize(int id)
    {
        return rowSizes[id];
    }

    public Block values(int channel)
    {
        return values.getBlock(channel);
    }

    public long retainedSize()
    {
        return INSTANCE_SIZE + sizeOf(ids) + sizeOf(rowSizes) + values.getRetainedSizeInBytes();
    }
}
