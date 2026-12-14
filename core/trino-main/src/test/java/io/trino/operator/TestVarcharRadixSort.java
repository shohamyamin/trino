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

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.block.BlockAssertions.createSlicesBlock;
import static io.trino.spi.predicate.Range.range;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

class TestVarcharRadixSort
{
    @Test
    void testUnsignedOrdering()
    {
        Slice[] keys = keys().toArray(Slice[]::new);
        Slice[] expected = keys.clone();
        Arrays.sort(expected);
        VarcharRadixSort.sort(keys);
        assertThat(keys).containsExactly(expected);
    }

    @Test
    void testJoinDomain()
    {
        List<Slice> keys = keys();
        ValueSet expected = ValueSet.copyOf(VARCHAR, keys);
        int distinctCount = expected.getDiscreteSet().size();
        Block dictionary = createSlicesBlock(keys);
        int[] ids = IntStream.range(0, keys.size() * 2).map(i -> i % keys.size()).toArray();
        Block input = DictionaryBlock.create(ids.length, dictionary, ids);
        JoinDomainBuilder builder = new JoinDomainBuilder(VARCHAR, distinctCount, DataSize.ofBytes(Long.MAX_VALUE), true, () -> {}, new TypeOperators());
        builder.add(input);
        assertThat(builder.build()).isEqualTo(Domain.create(expected, false));

        builder.add(RunLengthEncodedBlock.create(createSlicesBlock((Slice) null), 100));
        assertThat(builder.build()).isEqualTo(Domain.create(expected, true));

        Slice largest = utf8Slice("x");
        Slice smallest = utf8Slice("");
        JoinDomainBuilder limited = new JoinDomainBuilder(VARCHAR, 1, DataSize.ofBytes(Long.MAX_VALUE), true, () -> {}, new TypeOperators());
        limited.add(createSlicesBlock(largest, null, smallest));
        assertThat(limited.build()).isEqualTo(Domain.create(ValueSet.ofRanges(range(VARCHAR, smallest, true, largest, true)), true));
    }

    private static List<Slice> keys()
    {
        Random random = new Random(114);
        ImmutableList.Builder<Slice> keys = ImmutableList.builder();
        keys.add(utf8Slice(""), utf8Slice("猫"), utf8Slice("猫\0"), utf8Slice("🍐"));
        for (int i = 0; i < 4096; i++) {
            byte[] bytes = new byte[random.nextInt(2, 100)];
            random.nextBytes(bytes);
            keys.add(wrappedBuffer(bytes, 1, bytes.length - 2));
        }
        // Both long shared prefixes and many successive end-of-key buckets.
        String prefix = "a".repeat(4096);
        for (int i = 255; i >= 0; i--) {
            keys.add(utf8Slice(prefix + "\0".repeat(i)));
        }
        return keys.build();
    }
}
