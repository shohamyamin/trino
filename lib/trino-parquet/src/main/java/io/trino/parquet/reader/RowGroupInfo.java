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

import io.trino.parquet.metadata.PrunedBlockMetadata;
import org.apache.parquet.internal.filter2.columnindex.ColumnIndexStore;

import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * A row group to read. {@code rowRangeStart} and {@code rowRangeEnd} (exclusive) select
 * the rows of the row group to read, relative to its first row.
 */
public record RowGroupInfo(
        PrunedBlockMetadata prunedBlockMetadata,
        long fileRowOffset,
        Optional<ColumnIndexStore> columnIndexStore,
        long rowRangeStart,
        long rowRangeEnd)
{
    public RowGroupInfo
    {
        requireNonNull(prunedBlockMetadata, "prunedBlockMetadata is null");
        requireNonNull(columnIndexStore, "columnIndexStore is null");
        checkArgument(0 <= rowRangeStart && rowRangeStart <= rowRangeEnd && rowRangeEnd <= prunedBlockMetadata.getRowCount(),
                "Invalid row range [%s, %s) for a row group of %s rows",
                rowRangeStart,
                rowRangeEnd,
                prunedBlockMetadata.getRowCount());
    }

    public RowGroupInfo(PrunedBlockMetadata prunedBlockMetadata, long fileRowOffset, Optional<ColumnIndexStore> columnIndexStore)
    {
        this(prunedBlockMetadata, fileRowOffset, columnIndexStore, 0, prunedBlockMetadata.getRowCount());
    }

    public boolean isPartial()
    {
        return rowRangeStart != 0 || rowRangeEnd != prunedBlockMetadata.getRowCount();
    }

    /**
     * Returns the rows of the given part when the row group is divided into {@code partCount}
     * contiguous parts of nearly equal row counts.
     */
    public RowGroupInfo withPart(int part, int partCount)
    {
        checkArgument(0 <= part && part < partCount, "Invalid part %s of %s", part, partCount);
        long rowCount = prunedBlockMetadata.getRowCount();
        return new RowGroupInfo(
                prunedBlockMetadata,
                fileRowOffset,
                columnIndexStore,
                rowCount * part / partCount,
                rowCount * (part + 1) / partCount);
    }
}
