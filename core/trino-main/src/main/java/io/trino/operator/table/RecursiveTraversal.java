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
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.function.table.TableFunctionProcessorState.Blocked.blocked;
import static io.trino.spi.function.table.TableFunctionProcessorState.Finished.FINISHED;
import static io.trino.spi.function.table.TableFunctionProcessorState.Processed.produced;
import static io.trino.spi.function.table.TableFunctionProcessorState.Processed.usedInput;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.lang.Math.min;
import static java.util.concurrent.CompletableFuture.completedFuture;

public final class RecursiveTraversal
        implements TableFunctionProcessorProvider
{
    public record Handle(int maxDepth)
            implements ConnectorTableFunctionHandle {}

    @Override
    public TableFunctionDataProcessor getDataProcessor(ConnectorSession session, ConnectorTableFunctionHandle handle, MemoryContext memoryContext)
    {
        return new Processor(((Handle) handle).maxDepth(), memoryContext);
    }

    private static final class Processor
            implements TableFunctionDataProcessor
    {
        private static final long NULL_ID = Long.MIN_VALUE;
        private static final long INSTANCE_SIZE = instanceSize(Processor.class) + instanceSize(Heads.class) +
                2L * instanceSize(LongArrayList.class) + 2L * instanceSize(IntArrayList.class);

        private final int maxDepth;
        private final MemoryContext memoryContext;
        private final LongArrayList roots = new LongArrayList();
        // One-based linked lists of edge positions, including duplicate edges.
        private final Heads heads = new Heads();
        private final IntArrayList next = new IntArrayList();
        private final LongArrayList children = new LongArrayList();
        private final IntArrayList cursors = new IntArrayList();
        private int inputPosition;
        private int rootPosition;
        private long root;

        private Processor(int maxDepth, MemoryContext memoryContext)
        {
            this.maxDepth = maxDepth;
            this.memoryContext = memoryContext;
        }

        @Override
        public TableFunctionProcessorState process(@Nullable List<Optional<Page>> input)
        {
            if (input != null) {
                Page page = getOnlyElement(input).orElseThrow();
                index(page);
                updateMemory();
                if (inputPosition < page.getPositionCount()) {
                    return blocked(completedFuture(null));
                }
                inputPosition = 0;
                return usedInput();
            }

            PageBuilder output = new PageBuilder(ImmutableList.of(INTEGER, INTEGER, INTEGER));
            // Return to the driver regularly, including when unwinding a long path.
            for (int work = 0; work < MAX_BATCH_SIZE && !output.isFull(); work++) {
                long node;
                int depth = cursors.size();
                if (depth == 0) {
                    if (rootPosition == roots.size()) {
                        break;
                    }
                    root = roots.getLong(rootPosition++);
                    node = root;
                }
                else {
                    int edge = cursors.getInt(depth - 1);
                    if (edge == 0) {
                        cursors.popInt();
                        continue;
                    }
                    cursors.set(depth - 1, next.getInt(edge - 1));
                    node = children.getLong(edge - 1);
                }

                // NULL does not join, but must still be emitted as a root or child.
                int firstChild = node == NULL_ID ? 0 : heads.get((int) node);
                if (firstChild != 0) {
                    if (depth == maxDepth) {
                        throw new TrinoException(NOT_SUPPORTED, "Recursion depth limit exceeded (%s). Use 'max_recursion_depth' session property to modify the limit.".formatted(maxDepth));
                    }
                    cursors.add(firstChild);
                }
                output.declarePosition();
                writeId(output.getBlockBuilder(0), root);
                writeId(output.getBlockBuilder(1), node);
                INTEGER.writeInt(output.getBlockBuilder(2), depth);
            }
            updateMemory();
            if (!output.isEmpty()) {
                return produced(output.build());
            }
            if (cursors.isEmpty() && rootPosition == roots.size()) {
                return FINISHED;
            }
            return blocked(completedFuture(null));
        }

        private void index(Page page)
        {
            Block isRoot = page.getBlock(0);
            Block parents = page.getBlock(1);
            Block nodes = page.getBlock(2);
            int end = min(page.getPositionCount(), inputPosition + MAX_BATCH_SIZE);
            for (; inputPosition < end; inputPosition++) {
                long node = nodes.isNull(inputPosition) ? NULL_ID : INTEGER.getInt(nodes, inputPosition);
                if (BOOLEAN.getBoolean(isRoot, inputPosition)) {
                    roots.add(node);
                }
                else if (!parents.isNull(inputPosition)) {
                    children.add(node);
                    next.add(heads.put(INTEGER.getInt(parents, inputPosition), children.size()));
                }
            }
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

        private void updateMemory()
        {
            memoryContext.setBytes(INSTANCE_SIZE + heads.arraySizeInBytes() +
                    sizeOf(roots.elements()) + sizeOf(children.elements()) + sizeOf(next.elements()) + sizeOf(cursors.elements()));
        }
    }

    private static final class Heads
            extends Int2IntOpenHashMap
    {
        public long arraySizeInBytes()
        {
            return sizeOf(key) + sizeOf(value);
        }
    }
}
