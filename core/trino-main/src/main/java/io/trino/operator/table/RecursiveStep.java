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
package io.trino.operator.table;

import com.google.common.collect.ImmutableList;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.function.table.TableFunctionDataProcessor;
import io.trino.spi.function.table.TableFunctionProcessorProvider;
import io.trino.spi.function.table.TableFunctionProcessorState;
import it.unimi.dsi.fastutil.ints.Int2IntOpenHashMap;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.StandardErrorCode.GENERIC_INSUFFICIENT_RESOURCES;
import static io.trino.spi.function.table.TableFunctionProcessorState.Blocked.blocked;
import static io.trino.spi.function.table.TableFunctionProcessorState.Finished.FINISHED;
import static io.trino.spi.function.table.TableFunctionProcessorState.Processed.produced;
import static io.trino.spi.function.table.TableFunctionProcessorState.Processed.usedInput;
import static io.trino.spi.type.IntegerType.INTEGER;
import static it.unimi.dsi.fastutil.Hash.DEFAULT_LOAD_FACTOR;
import static it.unimi.dsi.fastutil.HashCommon.arraySize;
import static it.unimi.dsi.fastutil.HashCommon.maxFill;
import static it.unimi.dsi.fastutil.longs.LongArrays.EMPTY_ARRAY;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.clamp;
import static java.lang.Math.min;
import static java.util.concurrent.CompletableFuture.completedFuture;

public final class RecursiveStep
        implements TableFunctionProcessorProvider
{
    // The largest power-of-two table supported by fastutil's arraySize is 2^30.
    public static final int MAX_INDEX_KEYS = maxFill(1 << 30, DEFAULT_LOAD_FACTOR);

    public record Handle(int depth)
            implements ConnectorTableFunctionHandle {}

    @Override
    public TableFunctionDataProcessor getDataProcessor(ConnectorSession session, ConnectorTableFunctionHandle handle, MemoryContext memoryContext)
    {
        return new Processor(((Handle) handle).depth(), memoryContext);
    }

    private static final class Level
    {
        private static final long INSTANCE_SIZE = instanceSize(Level.class);

        private long[] ids = EMPTY_ARRAY;
        private long[] parents = EMPTY_ARRAY;
        private int size;
        // One-based positions. All occurrences of an id survive, including identical rows.
        private int[] firstMatch;
        private int[] nextMatch;

        public long retainedSize()
        {
            return INSTANCE_SIZE + sizeOf(ids) + sizeOf(parents) + sizeOf(firstMatch) + sizeOf(nextMatch);
        }
    }

    private static final class Processor
            implements TableFunctionDataProcessor
    {
        private static final long NULL_ID = Long.MIN_VALUE;
        private static final long INSTANCE_SIZE = instanceSize(Processor.class);
        private static final long INDEX_SIZE = instanceSize(Int2IntOpenHashMap.class);
        private static final long OUTPUT_ARRAY_SIZE = 3 * (sizeOfIntArray(MAX_BATCH_SIZE) + sizeOfLongArray(ceilDiv(MAX_BATCH_SIZE, Long.SIZE)));

        private final MemoryContext memoryContext;
        private final Level[] levels;
        private final int[] cursors;
        private int inputPosition;
        private int buildLevel;
        private Int2IntOpenHashMap heads;
        private int indexPosition;
        private int linkPosition;
        private int depth;
        private int rootPosition;

        private Processor(int targetDepth, MemoryContext memoryContext)
        {
            this.memoryContext = memoryContext;
            int length = targetDepth + 1;
            memoryContext.setBytes(INSTANCE_SIZE + sizeOfObjectArray(length) + sizeOfIntArray(length) +
                    length * (Level.INSTANCE_SIZE + 2 * sizeOf(EMPTY_ARRAY)));
            levels = new Level[length];
            Arrays.setAll(levels, _ -> new Level());
            cursors = new int[length];
            buildLevel = targetDepth;
        }

        @Override
        public TableFunctionProcessorState process(@Nullable List<Optional<Page>> input)
        {
            if (input != null) {
                Page page = getOnlyElement(input).orElseThrow();
                Block steps = page.getBlock(0);
                Block ids = page.getBlock(1);
                Block parents = page.getBlock(2);
                int end = inputPosition + min(page.getPositionCount() - inputPosition, MAX_BATCH_SIZE);
                for (; inputPosition < end; inputPosition++) {
                    int step = INTEGER.getInt(steps, inputPosition);
                    if (step != 0 && ids.isNull(inputPosition)) {
                        continue;
                    }
                    Level level = levels[step];
                    if (level.size == level.ids.length) {
                        grow(level);
                    }
                    level.ids[level.size] = ids.isNull(inputPosition) ? NULL_ID : INTEGER.getInt(ids, inputPosition);
                    level.parents[level.size] = parents.isNull(inputPosition) ? NULL_ID : INTEGER.getInt(parents, inputPosition);
                    level.size++;
                }
                if (inputPosition < page.getPositionCount()) {
                    return blocked(completedFuture(null));
                }
                inputPosition = 0;
                return usedInput();
            }

            if (buildLevel > 0) {
                for (int work = 0; work < MAX_BATCH_SIZE && buildLevel > 0; work++) {
                    link();
                }
                return blocked(completedFuture(null));
            }

            PageBuilder output = new PageBuilder(MAX_BATCH_SIZE, ImmutableList.of(INTEGER, INTEGER, INTEGER));
            Level roots = levels[0];
            for (int work = 0; work < MAX_BATCH_SIZE && !output.isFull(); work++) {
                if (depth == 0) {
                    if (rootPosition == roots.size) {
                        break;
                    }
                    cursors[1] = roots.firstMatch[rootPosition++];
                    depth++;
                    continue;
                }
                if (cursors[depth] == 0) {
                    depth--;
                    continue;
                }
                Level level = levels[depth];
                int position = cursors[depth] - 1;
                cursors[depth] = level.nextMatch[position];
                if (depth < levels.length - 1) {
                    depth++;
                    cursors[depth] = level.firstMatch[position];
                    continue;
                }
                if (output.isEmpty()) {
                    memoryContext.setBytes(retainedSize() + OUTPUT_ARRAY_SIZE);
                }
                output.declarePosition();
                writeId(output.getBlockBuilder(0), roots.ids[rootPosition - 1]);
                INTEGER.writeInt(output.getBlockBuilder(1), (int) level.ids[position]);
                writeId(output.getBlockBuilder(2), level.parents[position]);
            }
            if (!output.isEmpty()) {
                Page result = output.build();
                memoryContext.setBytes(retainedSize());
                return produced(result);
            }
            if (depth == 0 && rootPosition == roots.size) {
                return FINISHED;
            }
            return blocked(completedFuture(null));
        }

        private void grow(Level level)
        {
            int capacity = clamp(level.size + (long) level.size / 2, 16, Integer.MAX_VALUE - 8);
            // Reserve the replacement arrays while both old arrays are still live.
            memoryContext.setBytes(retainedSize() + 2 * sizeOfLongArray(capacity));
            level.ids = Arrays.copyOf(level.ids, capacity);
            level.parents = Arrays.copyOf(level.parents, capacity);
            memoryContext.setBytes(retainedSize());
        }

        // Work backwards so a row is reachable only if it can complete a path of the target length.
        private void link()
        {
            Level current = levels[buildLevel];
            Level previous = levels[buildLevel - 1];
            if (heads == null) {
                // An underestimated level may have more rows than the index can hold keys.
                // Duplicate ids still fit because their links are stored separately.
                int rows = current.size;
                int expectedKeys = min(rows, MAX_INDEX_KEYS);
                int capacity = arraySize(expectedKeys, DEFAULT_LOAD_FACTOR) + 1;
                memoryContext.setBytes(retainedSize() + INDEX_SIZE + 2 * sizeOfIntArray(capacity) +
                        sizeOfIntArray(rows) + sizeOfIntArray(previous.size));
                heads = new Int2IntOpenHashMap(expectedKeys);
                current.nextMatch = new int[rows];
                previous.firstMatch = new int[previous.size];
            }
            if (indexPosition < current.size) {
                int position = indexPosition++;
                if (current.firstMatch == null || current.firstMatch[position] != 0) {
                    int id = (int) current.ids[position];
                    if (heads.size() == MAX_INDEX_KEYS && !heads.containsKey(id)) {
                        throw new TrinoException(GENERIC_INSUFFICIENT_RESOURCES, "Recursive step index cannot exceed %s distinct keys".formatted(MAX_INDEX_KEYS));
                    }
                    current.nextMatch[position] = heads.put(id, position + 1);
                }
                return;
            }
            if (linkPosition < previous.size) {
                long parent = previous.parents[linkPosition];
                if (parent != NULL_ID) {
                    previous.firstMatch[linkPosition] = heads.get((int) parent);
                }
                linkPosition++;
                return;
            }
            heads = null;
            // Only the root id and terminal row are needed once the links have been built.
            previous.parents = EMPTY_ARRAY;
            if (buildLevel < levels.length - 1) {
                current.ids = EMPTY_ARRAY;
            }
            indexPosition = 0;
            linkPosition = 0;
            buildLevel--;
            memoryContext.setBytes(retainedSize());
        }

        private static void writeId(BlockBuilder builder, long id)
        {
            if (id == NULL_ID) {
                builder.appendNull();
            }
            else {
                INTEGER.writeInt(builder, (int) id);
            }
        }

        // The operator accounts for the buffered PagesIndex and pending output separately.
        private long retainedSize()
        {
            long bytes = INSTANCE_SIZE + sizeOf(levels) + sizeOf(cursors);
            for (Level level : levels) {
                bytes += level.retainedSize();
            }
            return bytes;
        }
    }
}
