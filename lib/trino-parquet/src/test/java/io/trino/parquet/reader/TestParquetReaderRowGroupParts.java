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
package io.trino.parquet.reader;

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.joda.time.DateTimeZone.UTC;

final class TestParquetReaderRowGroupParts
{
    private static final int ROW_COUNT = 20_000;
    private static final ArrayType ARRAY_TYPE = new ArrayType(BIGINT);
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, VARCHAR, ARRAY_TYPE);
    private static final List<String> COLUMN_NAMES = ImmutableList.of("id", "name", "elements");

    @Test
    void testPartsReadEveryRowOnce()
            throws IOException
    {
        ParquetDataSource dataSource = createDataSource();
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        assertThat(parquetMetadata.getBlocks().size()).isGreaterThan(1);

        Map<Long, List<Object>> expected = readRows(dataSource, parquetMetadata, rowGroups -> rowGroups, new int[] {0, 1, 2});
        assertThat(expected).hasSize(ROW_COUNT);

        for (int partCount : new int[] {2, 3, 11}) {
            // columns are loaded in different orders to cover lazily loaded columns
            for (int[] loadOrder : new int[][] {{0, 1, 2}, {2, 0, 1}, {1}}) {
                Map<Long, List<Object>> actual = new HashMap<>();
                for (int part = 0; part < partCount; part++) {
                    Map<Long, List<Object>> partRows = readRows(dataSource, parquetMetadata, withPart(part, partCount), loadOrder);
                    partRows.keySet().forEach(row -> assertThat(actual).doesNotContainKey(row));
                    actual.putAll(partRows);
                }
                assertThat(actual).hasSize(ROW_COUNT);
                for (Map.Entry<Long, List<Object>> entry : actual.entrySet()) {
                    List<Object> expectedRow = expected.get(entry.getKey());
                    for (int column : loadOrder) {
                        assertThat(entry.getValue().get(column)).isEqualTo(expectedRow.get(column));
                    }
                }
            }
        }
    }

    @Test
    void testPartSkipsPagesBeforeItsRows()
            throws IOException
    {
        ParquetDataSource dataSource = createDataSource();
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());

        int wholeFilePages = countDataPages(dataSource, parquetMetadata, rowGroups -> rowGroups);
        int lastPartPages = countDataPages(dataSource, parquetMetadata, withPart(3, 4));
        assertThat(wholeFilePages).isGreaterThan(20);
        // the last quarter of each row group reads about a quarter of the pages
        assertThat(lastPartPages).isLessThan(wholeFilePages / 2);
    }

    private static Function<List<RowGroupInfo>, List<RowGroupInfo>> withPart(int part, int partCount)
    {
        return rowGroups -> rowGroups.stream()
                .map(rowGroup -> rowGroup.withPart(part, partCount))
                .filter(rowGroup -> rowGroup.rowRangeEnd() > rowGroup.rowRangeStart())
                .collect(toImmutableList());
    }

    private static ParquetDataSource createDataSource()
            throws IOException
    {
        BlockBuilder ids = BIGINT.createBlockBuilder(null, ROW_COUNT);
        BlockBuilder names = VARCHAR.createBlockBuilder(null, ROW_COUNT);
        ArrayBlockBuilder elements = (ArrayBlockBuilder) ARRAY_TYPE.createBlockBuilder(null, ROW_COUNT);
        for (int i = 0; i < ROW_COUNT; i++) {
            BIGINT.writeLong(ids, i);
            if (i % 7 == 0) {
                names.appendNull();
            }
            else {
                VARCHAR.writeSlice(names, utf8Slice("name" + i));
            }
            if (i % 5 == 0) {
                elements.appendNull();
            }
            else {
                long first = i;
                int count = i % 3;
                elements.buildEntry(elementBuilder -> {
                    for (int j = 0; j < count; j++) {
                        BIGINT.writeLong(elementBuilder, first + j);
                    }
                });
            }
        }
        ParquetWriterOptions writerOptions = ParquetWriterOptions.builder()
                .setMaxRowGroupRowCount(7_000)
                .setMaxPageSize(DataSize.ofBytes(1_000))
                .setBatchSize(100)
                .build();
        return new TestingParquetDataSource(
                writeParquetFile(writerOptions, TYPES, COLUMN_NAMES, ImmutableList.of(new Page(ids.build(), names.build(), elements.build()))),
                ParquetReaderOptions.defaultOptions());
    }

    private static Map<Long, List<Object>> readRows(
            ParquetDataSource dataSource,
            ParquetMetadata parquetMetadata,
            Function<List<RowGroupInfo>, List<RowGroupInfo>> rowGroupsMapper,
            int[] loadOrder)
            throws IOException
    {
        Map<Long, List<Object>> rows = new HashMap<>();
        try (ParquetReader reader = createReader(dataSource, parquetMetadata, rowGroupsMapper)) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                Block[] blocks = new Block[TYPES.size()];
                for (int column : loadOrder) {
                    blocks[column] = page.getBlock(column);
                }
                Block rowNumbers = page.getBlock(TYPES.size());
                for (int position = 0; position < page.getPositionCount(); position++) {
                    long rowNumber = BIGINT.getLong(rowNumbers, position);
                    List<Object> row = Arrays.asList(new Object[TYPES.size()]);
                    for (int column : loadOrder) {
                        row.set(column, TYPES.get(column).getObjectValue(blocks[column], position));
                    }
                    if (row.get(0) != null) {
                        // the id column holds the row number in the file
                        assertThat(row.get(0)).isEqualTo(rowNumber);
                    }
                    assertThat(rows.put(rowNumber, row)).isNull();
                }
            }
        }
        return rows;
    }

    private static int countDataPages(ParquetDataSource dataSource, ParquetMetadata parquetMetadata, Function<List<RowGroupInfo>, List<RowGroupInfo>> rowGroupsMapper)
            throws IOException
    {
        try (ParquetReader reader = createReader(dataSource, parquetMetadata, rowGroupsMapper)) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                page.getBlock(0);
            }
            return reader.getDataPageReadCount();
        }
    }

    private static ParquetReader createReader(ParquetDataSource dataSource, ParquetMetadata parquetMetadata, Function<List<RowGroupInfo>, List<RowGroupInfo>> rowGroupsMapper)
            throws IOException
    {
        return createParquetReader(
                dataSource,
                parquetMetadata,
                ParquetReaderOptions.defaultOptions(),
                newSimpleAggregatedMemoryContext(),
                TYPES,
                COLUMN_NAMES,
                TupleDomain.all(),
                false,
                UTC,
                exception -> {
                    throwIfUnchecked(exception);
                    return new RuntimeException(exception);
                },
                true,
                rowGroupsMapper);
    }
}
