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

import com.google.common.collect.HashMultiset;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Multiset;
import io.trino.RowPagesBuilder;
import io.trino.spi.Page;
import io.trino.spi.function.table.TableFunctionDataProcessor;
import io.trino.spi.function.table.TableFunctionProcessorState;
import io.trino.spi.function.table.TableFunctionProcessorState.Blocked;
import io.trino.spi.function.table.TableFunctionProcessorState.Processed;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.function.table.TableFunctionProcessorState.Finished.FINISHED;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static java.lang.Integer.MAX_VALUE;
import static java.lang.Integer.MIN_VALUE;
import static java.util.Collections.nCopies;
import static java.util.Collections.shuffle;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRecursiveStepProcessor
{
    private record Input(int step, Integer id, Integer parent) {}

    private record Output(Integer root, Integer id, Integer parent) {}

    @Test
    public void testIndependentMultigraphs()
            throws IOException
    {
        Integer[] keys = {null, MIN_VALUE, MAX_VALUE, -1, 0, 1, 2};
        for (int depth = 1; depth <= 5; depth++) {
            for (int trial = 0; trial < 24; trial++) {
                int seed = 100 * depth + trial;
                Random random = new Random(seed);
                List<Input> rows = new ArrayList<>();
                // Keep a bounded cycle reachable from duplicate nullable roots.
                rows.addAll(nCopies(2, new Input(0, null, MIN_VALUE)));
                rows.add(new Input(0, MAX_VALUE, null));
                for (int step = 0; step <= depth; step++) {
                    if (step > 0) {
                        int id = step % 2 == 1 ? MIN_VALUE : MAX_VALUE;
                        rows.add(new Input(step, id, id == MIN_VALUE ? MAX_VALUE : MIN_VALUE));
                        rows.add(new Input(step, null, MIN_VALUE));
                        if (step == depth) {
                            rows.addAll(nCopies(2, new Input(step, id, null)));
                        }
                    }
                    int size = random.nextInt(2, 10);
                    for (int index = 0; index < size; index++) {
                        rows.add(new Input(step, keys[random.nextInt(keys.length)], keys[random.nextInt(keys.length)]));
                    }
                }
                if (trial <= depth) {
                    int missingStep = trial;
                    rows.removeIf(row -> row.step() == missingStep);
                }
                assertMatchesNestedLoop(rows, depth, seed, random.nextInt(1, 8));
            }
        }
    }

    @Test
    public void testResumeAndReleaseIntermediateLevel()
            throws IOException
    {
        List<Input> rows = new ArrayList<>();
        rows.add(new Input(0, MIN_VALUE, 0));
        rows.addAll(nCopies(MAX_BATCH_SIZE + 1, new Input(1, 0, MAX_VALUE)));
        rows.add(new Input(2, MAX_VALUE, null));
        rows.add(new Input(2, MAX_VALUE, MIN_VALUE));
        assertMatchesNestedLoop(rows, 2, 617, MAX_BATCH_SIZE + 1);
    }

    private static Multiset<Output> nestedLoop(List<Input> rows, int depth)
    {
        List<Output> paths = new ArrayList<>();
        for (Input root : rows) {
            if (root.step() == 0) {
                paths.add(new Output(root.id(), root.id(), root.parent()));
            }
        }
        for (int step = 1; step <= depth; step++) {
            int currentStep = step;
            List<Input> edges = rows.stream().filter(row -> row.step() == currentStep).toList();
            List<Output> next = new ArrayList<>();
            for (Output path : paths) {
                for (Input edge : edges) {
                    if (path.parent() != null && path.parent().equals(edge.id())) {
                        next.add(new Output(path.root(), edge.id(), edge.parent()));
                    }
                }
            }
            paths = next;
        }
        return HashMultiset.create(paths);
    }

    private static void assertMatchesNestedLoop(List<Input> rows, int depth, int seed, int firstPageSize)
            throws IOException
    {
        Multiset<Output> expected = nestedLoop(rows, depth);
        Random random = new Random(seed);
        shuffle(rows, random);
        RowPagesBuilder pages = rowPagesBuilder(INTEGER, INTEGER, INTEGER);
        int remaining = firstPageSize;
        for (Input row : rows) {
            pages.row(row.step(), row.id(), row.parent());
            remaining--;
            if (remaining == 0) {
                pages.pageBreak();
                remaining = random.nextInt(1, 10);
            }
        }

        AtomicLong reserved = new AtomicLong();
        TableFunctionDataProcessor processor = new RecursiveStep().getDataProcessor(SESSION, new RecursiveStep.Handle(depth), reserved::set);
        try {
            for (Page page : pages.build()) {
                List<Optional<Page>> input = ImmutableList.of(Optional.of(page));
                TableFunctionProcessorState state = processor.process(input);
                if (page.getPositionCount() > MAX_BATCH_SIZE) {
                    assertThat(((Blocked) state).getFuture()).isCompleted();
                    state = processor.process(input);
                }
                Processed consumed = (Processed) state;
                assertThat(consumed.isUsedInput()).isTrue();
                assertThat(consumed.getResult()).isNull();
            }

            long buffered = reserved.get();
            Multiset<Output> actual = HashMultiset.create();
            int outputPages = 0;
            for (int call = 0; call < 100; call++) {
                TableFunctionProcessorState state = processor.process(null);
                if (state == FINISHED) {
                    assertThat(actual.entrySet()).as("seed %s, depth %s", seed, depth).isEqualTo(expected.entrySet());
                    if (firstPageSize > MAX_BATCH_SIZE) {
                        assertThat(outputPages).isGreaterThan(1);
                        assertThat(reserved.get()).isLessThan(buffered);
                    }
                    return;
                }
                if (state instanceof Blocked blocked) {
                    assertThat(blocked.getFuture()).isCompleted();
                    continue;
                }
                Processed produced = (Processed) state;
                assertThat(produced.isUsedInput()).isFalse();
                Page page = produced.getResult();
                assertThat(page.getPositionCount()).isPositive();
                outputPages++;
                for (int position = 0; position < page.getPositionCount(); position++) {
                    actual.add(new Output(
                            (Integer) INTEGER.getObjectValue(page.getBlock(0), position),
                            (Integer) INTEGER.getObjectValue(page.getBlock(1), position),
                            (Integer) INTEGER.getObjectValue(page.getBlock(2), position)));
                }
            }
            throw new AssertionError("Processor did not finish for seed " + seed);
        }
        finally {
            processor.close();
        }
    }
}
