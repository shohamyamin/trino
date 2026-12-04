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
package io.trino.parquet.reader.flat;

import io.trino.parquet.reader.decoders.ValueDecoder;

import static io.trino.spi.block.Bitmap.getBits;

interface PrimitiveArrayColumnAdapter<T>
        extends ColumnAdapter<T>
{
    @Override
    default void readNullableValues(ValueDecoder<T> decoder, T values, long[] valueIsValid, int offset, int nonNullCount, int valueCount)
    {
        if (nonNullCount == 0) {
            return;
        }
        decoder.read(values, offset, nonNullCount);

        // Expand backwards: each destination is at or after its packed source. Once the
        // two ends meet, the remaining prefix is already in place.
        int sourceEnd = offset + nonNullCount;
        int end = offset + valueCount;
        while (end > sourceEnd && sourceEnd > offset) {
            int width = Math.min(Long.SIZE, end - offset);
            int start = end - width;
            long bits = getBits(valueIsValid, 0, start, width);
            if (Long.bitCount(bits) == width) {
                sourceEnd -= width;
                copyValues(values, sourceEnd, values, start, width);
            }
            else {
                long reversed = Long.reverse(bits);
                while (reversed != 0) {
                    int position = start + (Long.SIZE - 1 - Long.numberOfTrailingZeros(reversed));
                    sourceEnd--;
                    copyValue(values, sourceEnd, values, position);
                    reversed &= reversed - 1;
                }
            }
            end = start;
        }
    }
}
