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

import io.trino.spi.function.AccumulatorStateFactory;

import java.util.Arrays;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.array.BigArrays.SEGMENT_SIZE;
import static java.lang.Math.max;

public class ColumnCountStateFactory
        implements AccumulatorStateFactory<ColumnCountState>
{
    @Override
    public ColumnCountState createSingleState()
    {
        return new SingleState();
    }

    @Override
    public ColumnCountState createGroupedState()
    {
        return new GroupedState();
    }

    private static final class SingleState
            implements ColumnCountState
    {
        private static final int INSTANCE_SIZE = instanceSize(SingleState.class);
        private long value;

        @Override
        public long getValue()
        {
            return value;
        }

        @Override
        public void setValue(long value)
        {
            this.value = value;
        }

        @Override
        public ColumnCountState copy()
        {
            SingleState copy = new SingleState();
            copy.value = value;
            return copy;
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE;
        }
    }

    private static final class GroupedState
            extends AbstractGroupedAccumulatorState
            implements ColumnCountState
    {
        private static final int INSTANCE_SIZE = instanceSize(GroupedState.class);
        private static final int SEGMENT_SHIFT = Integer.numberOfTrailingZeros(SEGMENT_SIZE);
        private static final long SEGMENT_BYTES = sizeOfLongArray(SEGMENT_SIZE);
        // Groups with no selected non-null input can share read-only zeros, including during combine.
        private static final long[] ZERO_SEGMENT = new long[SEGMENT_SIZE];

        private long[][] segments = {ZERO_SEGMENT};
        private int allocatedSegments;

        @Override
        public void ensureCapacity(int size)
        {
            int required = Math.ceilDiv(size, SEGMENT_SIZE);
            if (required > segments.length) {
                int oldLength = segments.length;
                segments = Arrays.copyOf(segments, max(required, oldLength * 2));
                Arrays.fill(segments, oldLength, segments.length, ZERO_SEGMENT);
            }
        }

        @Override
        public long getValue()
        {
            int groupId = getGroupId();
            return segments[groupId >>> SEGMENT_SHIFT][groupId & (SEGMENT_SIZE - 1)];
        }

        @Override
        public void setValue(long value)
        {
            int groupId = getGroupId();
            int index = groupId >>> SEGMENT_SHIFT;
            long[] segment = segments[index];
            if (segment == ZERO_SEGMENT) {
                if (value == 0) {
                    return;
                }
                segment = new long[SEGMENT_SIZE];
                segments[index] = segment;
                allocatedSegments++;
            }
            segment[groupId & (SEGMENT_SIZE - 1)] = value;
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE + sizeOf(segments) + allocatedSegments * SEGMENT_BYTES;
        }
    }
}
