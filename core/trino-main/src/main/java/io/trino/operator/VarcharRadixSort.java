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
package io.trino.operator;

import io.airlift.slice.Slice;

import java.util.ArrayDeque;
import java.util.Arrays;

import static java.lang.Math.min;

final class VarcharRadixSort
{
    private static final int MAX_PARTITIONS_PER_KEY = 16;
    private static final int SMALL_BUCKET_SIZE = 64;

    private VarcharRadixSort() {}

    private record Partition(int start, int end, int prefixLength, int depth) {}

    public static void sort(Slice[] keys)
    {
        if (keys.length <= SMALL_BUCKET_SIZE) {
            Arrays.sort(keys);
            return;
        }
        Slice[] scratch = new Slice[keys.length];
        int[] offsets = new int[257];
        ArrayDeque<Partition> pending = new ArrayDeque<>();
        pending.push(new Partition(0, keys.length, 0, 0));
        while (!pending.isEmpty()) {
            Partition partition = pending.pop();
            int start = partition.start();
            int end = partition.end();
            int index = commonPrefixLength(keys, start, end, partition.prefixLength());
            Arrays.fill(offsets, 0);
            for (int i = start; i < end; i++) {
                offsets[bucket(keys[i], index)]++;
            }
            int next = start;
            for (int i = 0; i < offsets.length; i++) {
                int count = offsets[i];
                offsets[i] = next;
                next += count;
            }
            for (int i = start; i < end; i++) {
                scratch[offsets[bucket(keys[i], index)]++] = keys[i];
            }
            System.arraycopy(scratch, start, keys, start, end - start);

            // Offsets now point past each bucket. Bucket zero (end of key) is already sorted.
            for (int i = 1; i < offsets.length; i++) {
                int bucketStart = offsets[i - 1];
                int bucketEnd = offsets[i];
                if (bucketEnd - bucketStart <= 1) {
                    continue;
                }
                if (bucketEnd - bucketStart <= SMALL_BUCKET_SIZE || partition.depth() + 1 == MAX_PARTITIONS_PER_KEY) {
                    Arrays.sort(keys, bucketStart, bucketEnd);
                }
                else {
                    pending.push(new Partition(bucketStart, bucketEnd, index + 1, partition.depth() + 1));
                }
            }
        }
    }

    private static int bucket(Slice key, int index)
    {
        return index == key.length() ? 0 : Byte.toUnsignedInt(key.getByte(index)) + 1;
    }

    private static int commonPrefixLength(Slice[] keys, int start, int end, int prefixLength)
    {
        Slice first = keys[start];
        int length = first.length();
        for (int i = start + 1; i < end && length > prefixLength; i++) {
            Slice key = keys[i];
            length = min(length, key.length());
            int mismatch = Arrays.mismatch(
                    first.byteArray(),
                    first.byteArrayOffset() + prefixLength,
                    first.byteArrayOffset() + length,
                    key.byteArray(),
                    key.byteArrayOffset() + prefixLength,
                    key.byteArrayOffset() + length);
            if (mismatch >= 0) {
                length = prefixLength + mismatch;
            }
        }
        return length;
    }
}
