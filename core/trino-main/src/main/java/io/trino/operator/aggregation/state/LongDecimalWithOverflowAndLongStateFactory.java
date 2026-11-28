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

import io.trino.array.LongBigArray;
import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateFactory;

import static io.airlift.slice.SizeOf.SIZE_OF_LONG;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static java.lang.System.arraycopy;

public class LongDecimalWithOverflowAndLongStateFactory
        implements AccumulatorStateFactory<LongDecimalWithOverflowAndLongState>
{
    @Override
    public LongDecimalWithOverflowAndLongState createSingleState()
    {
        return new SingleLongDecimalWithOverflowAndLongState();
    }

    @Override
    public LongDecimalWithOverflowAndLongState createGroupedState()
    {
        return new GroupedLongDecimalWithOverflowAndLongState();
    }

    private static final class GroupedLongDecimalWithOverflowAndLongState
            extends AbstractGroupedAccumulatorState
            implements LongDecimalWithOverflowAndLongState
    {
        private static final int INSTANCE_SIZE = instanceSize(GroupedLongDecimalWithOverflowAndLongState.class);
        // The fields of a group are kept next to each other, so that updating
        // a group touches a single cache line. The stride is a power of two,
        // so a group never spans two segments of the big array.
        private static final int STRIDE = 4;
        // the high and the low half of the decimal
        private static final int DECIMAL = 0;
        private static final int LONG = 2;
        private static final int OVERFLOW = 3;

        /**
         * Stores, for each group, the 128-bit decimal as a pair of longs,
         * followed by the long value and the overflow.
         */
        private final LongBigArray values = new LongBigArray();

        @Override
        public void ensureCapacity(int size)
        {
            values.ensureCapacity(size * (long) STRIDE);
        }

        private long index(int field)
        {
            return (long) getGroupId() * STRIDE + field;
        }

        @Override
        public long getLong()
        {
            return values.get(index(LONG));
        }

        @Override
        public void setLong(long value)
        {
            values.set(index(LONG), value);
        }

        @Override
        public void addLong(long value)
        {
            values.add(index(LONG), value);
        }

        @Override
        public long[] getDecimalArray()
        {
            return values.getSegment(index(DECIMAL));
        }

        @Override
        public int getDecimalArrayOffset()
        {
            return values.getOffset(index(DECIMAL));
        }

        @Override
        public long getOverflow()
        {
            return values.get(index(OVERFLOW));
        }

        @Override
        public void setOverflow(long overflow)
        {
            values.set(index(OVERFLOW), overflow);
        }

        @Override
        public void addOverflow(long overflow)
        {
            if (overflow != 0) {
                values.add(index(OVERFLOW), overflow);
            }
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE + values.sizeOf();
        }
    }

    private static final class SingleLongDecimalWithOverflowAndLongState
            implements LongDecimalWithOverflowAndLongState
    {
        private static final int INSTANCE_SIZE = instanceSize(SingleLongDecimalWithOverflowAndLongState.class);
        private static final int SIZE = (int) sizeOf(new long[2]) + SIZE_OF_LONG + SIZE_OF_LONG;

        private final long[] unscaledDecimal = new long[2];
        private long longValue;
        private long overflow;

        public SingleLongDecimalWithOverflowAndLongState() {}

        // for copying
        private SingleLongDecimalWithOverflowAndLongState(long[] unscaledDecimal, long longValue, long overflow)
        {
            arraycopy(unscaledDecimal, 0, this.unscaledDecimal, 0, 2);
            this.longValue = longValue;
            this.overflow = overflow;
        }

        @Override
        public long getLong()
        {
            return longValue;
        }

        @Override
        public void setLong(long longValue)
        {
            this.longValue = longValue;
        }

        @Override
        public void addLong(long value)
        {
            longValue += value;
        }

        @Override
        public long[] getDecimalArray()
        {
            return unscaledDecimal;
        }

        @Override
        public int getDecimalArrayOffset()
        {
            return 0;
        }

        @Override
        public long getOverflow()
        {
            return overflow;
        }

        @Override
        public void setOverflow(long overflow)
        {
            this.overflow = overflow;
        }

        @Override
        public void addOverflow(long overflow)
        {
            this.overflow += overflow;
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE + SIZE;
        }

        @Override
        public AccumulatorState copy()
        {
            return new SingleLongDecimalWithOverflowAndLongState(unscaledDecimal, longValue, overflow);
        }
    }
}
