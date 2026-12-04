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
package io.trino.operator.aggregation;

import com.google.common.collect.ImmutableList;
import io.trino.operator.AggregationMetrics;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.OptionalInt;

import static io.trino.array.BigArrays.SEGMENT_SIZE;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static org.assertj.core.api.Assertions.assertThat;

public class TestCountColumnAggregation
        extends AbstractTestAggregationFunction
{
    @Test
    public void testSparseGroupedCount()
    {
        TestingAggregationFunction function = functionResolution.getAggregateFunction("count", fromTypes(BIGINT));
        GroupedAggregator partial = function.createAggregatorFactory(PARTIAL, ImmutableList.of(0), OptionalInt.empty())
                .createGroupedAggregator(new AggregationMetrics());
        int groupCount = 128 * SEGMENT_SIZE;
        int last = groupCount - 1;
        int middle = groupCount / 2;
        partial.processPage(groupCount, new int[] {0, middle, last}, new Page(createLongsBlock(null, null, null)));
        long emptySize = partial.getEstimatedSize();
        assertThat(emptySize).isLessThan((long) SEGMENT_SIZE * Long.BYTES);

        partial.processPage(groupCount, new int[] {last, middle, 0, last}, new Page(createLongsBlock(1L, null, 2L, 3L)));
        assertThat(partial.getEstimatedSize() - emptySize)
                .isBetween(2L * SEGMENT_SIZE * Long.BYTES, 3L * SEGMENT_SIZE * Long.BYTES);

        BlockBuilder partials = BIGINT.createFixedSizeBlockBuilder(3);
        for (int group : new int[] {last, middle, 0}) {
            partial.evaluate(group, partials);
        }
        GroupedAggregator combined = function.createAggregatorFactory(FINAL, ImmutableList.of(0), OptionalInt.empty())
                .createGroupedAggregator(new AggregationMetrics());
        combined.processPage(groupCount, new int[] {0, middle, last}, new Page(partials.build()));
        assertThat(combined.getEstimatedSize()).isEqualTo(partial.getEstimatedSize());
        int next = groupCount * 2 - 1;
        combined.processPage(next + 1, new int[] {last, last - 1, next}, new Page(createLongsBlock(0L, 4L, 0L)));
        assertThat(combined.getEstimatedSize() - partial.getEstimatedSize()).isLessThan((long) SEGMENT_SIZE * Long.BYTES);

        BlockBuilder output = BIGINT.createFixedSizeBlockBuilder(5);
        for (int group : new int[] {0, middle, last - 1, last, next}) {
            combined.evaluate(group, output);
        }
        assertBlockEquals(BIGINT, output.build(), createLongsBlock(2L, 0L, 4L, 1L, 0L));
    }

    @Override
    protected Block[] getSequenceBlocks(int start, int length)
    {
        BlockBuilder blockBuilder = BIGINT.createFixedSizeBlockBuilder(length);
        for (int i = start; i < start + length; i++) {
            BIGINT.writeLong(blockBuilder, i);
        }
        return new Block[] {blockBuilder.build()};
    }

    @Override
    protected Number getExpectedValue(int start, int length)
    {
        return (long) length;
    }

    @Override
    protected String getFunctionName()
    {
        return "count";
    }

    @Override
    protected List<Type> getFunctionParameterTypes()
    {
        return ImmutableList.of(BIGINT);
    }
}
