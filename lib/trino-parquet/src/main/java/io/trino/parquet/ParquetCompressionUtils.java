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
package io.trino.parquet;

import io.airlift.compress.v3.Decompressor;
import io.airlift.compress.v3.lz4.Lz4Decompressor;
import io.airlift.compress.v3.lzo.LzoDecompressor;
import io.airlift.compress.v3.snappy.SnappyDecompressor;
import io.airlift.compress.v3.zstd.ZstdDecompressor;
import io.airlift.slice.Slice;
import jakarta.annotation.Nullable;
import org.apache.parquet.format.CompressionCodec;

import java.io.IOException;
import java.util.Arrays;
import java.util.zip.GZIPInputStream;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.SIZE_OF_INT;
import static io.airlift.slice.SizeOf.SIZE_OF_LONG;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.wrappedBuffer;
import static java.lang.Math.min;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public final class ParquetCompressionUtils
{
    private static final int GZIP_BUFFER_SIZE = 8 * 1024;

    private ParquetCompressionUtils() {}

    public static Slice decompress(ParquetDataSourceId dataSourceId, CompressionCodec codec, Slice input, int uncompressedSize)
            throws IOException
    {
        return decompress(dataSourceId, codec, input, uncompressedSize, null);
    }

    /**
     * Decompresses {@code input}. When {@code reusableBuffer} is not null and large enough,
     * the output is written to it and the returned slice wraps it; otherwise a new array is
     * allocated. Callers that pass a buffer may reuse the backing array of the returned slice
     * ({@link Slice#byteArray()}) for the next call once they no longer need the output, unless
     * the codec is {@code UNCOMPRESSED}, in which case the input is returned.
     */
    public static Slice decompress(ParquetDataSourceId dataSourceId, CompressionCodec codec, Slice input, int uncompressedSize, @Nullable byte[] reusableBuffer)
            throws IOException
    {
        requireNonNull(input, "input is null");

        if (input.length() == 0) {
            return EMPTY_SLICE;
        }

        return switch (codec) {
            case UNCOMPRESSED -> input;
            case GZIP -> decompressGzip(input, uncompressedSize, reusableBuffer);
            case SNAPPY -> decompressSnappy(input, uncompressedSize, reusableBuffer);
            case LZO -> decompressLZO(input, uncompressedSize, reusableBuffer);
            case LZ4 -> decompressLz4(input, uncompressedSize, reusableBuffer);
            case ZSTD -> decompressZstd(input, uncompressedSize, reusableBuffer);
            case BROTLI, LZ4_RAW -> throw new ParquetCorruptionException(dataSourceId, "Codec not supported in Parquet: %s", codec);
        };
    }

    private static byte[] outputBuffer(@Nullable byte[] reusableBuffer, int size)
    {
        if (reusableBuffer != null && reusableBuffer.length >= size) {
            return reusableBuffer;
        }
        return new byte[size];
    }

    private static Slice decompressSnappy(Slice input, int uncompressedSize, @Nullable byte[] reusableBuffer)
    {
        // Snappy decompressor is more efficient if there's at least a long's worth of extra space
        // in the output buffer
        int outputLength = uncompressedSize + SIZE_OF_LONG;
        byte[] buffer = outputBuffer(reusableBuffer, outputLength);
        int actualUncompressedSize = decompress(SnappyDecompressor.create(), input, 0, input.length(), buffer, 0, outputLength);
        if (actualUncompressedSize != uncompressedSize) {
            throw new IllegalArgumentException(format("Invalid uncompressedSize for SNAPPY input. Expected %s, actual: %s", uncompressedSize, actualUncompressedSize));
        }
        return wrappedBuffer(buffer, 0, uncompressedSize);
    }

    private static Slice decompressZstd(Slice input, int uncompressedSize, @Nullable byte[] reusableBuffer)
    {
        byte[] buffer = outputBuffer(reusableBuffer, uncompressedSize);
        int actualUncompressedSize = decompress(ZstdDecompressor.create(), input, 0, input.length(), buffer, 0, uncompressedSize);
        if (buffer == reusableBuffer && actualUncompressedSize < uncompressedSize) {
            // a new array would hold zeros after the decompressed data
            Arrays.fill(buffer, actualUncompressedSize, uncompressedSize, (byte) 0);
        }
        return wrappedBuffer(buffer, 0, uncompressedSize);
    }

    private static Slice decompressGzip(Slice input, int uncompressedSize, @Nullable byte[] reusableBuffer)
            throws IOException
    {
        if (uncompressedSize == 0) {
            return EMPTY_SLICE;
        }

        try (GZIPInputStream gzipInputStream = new GZIPInputStream(input.getInput(), min(GZIP_BUFFER_SIZE, input.length()))) {
            byte[] buffer = outputBuffer(reusableBuffer, uncompressedSize);
            int bytesRead = gzipInputStream.readNBytes(buffer, 0, uncompressedSize);
            if (bytesRead != uncompressedSize) {
                throw new IllegalArgumentException(format("Invalid uncompressedSize for GZIP input. Expected %s, actual: %s", uncompressedSize, bytesRead));
            }
            // Verify we're at EOF and aren't truncating the input
            checkArgument(gzipInputStream.read() == -1, "Invalid uncompressedSize for GZIP input. Actual size exceeds %s bytes", uncompressedSize);
            return wrappedBuffer(buffer, 0, bytesRead);
        }
    }

    private static Slice decompressLz4(Slice input, int uncompressedSize, @Nullable byte[] reusableBuffer)
    {
        return decompressFramed(Lz4Decompressor.create(), input, uncompressedSize, reusableBuffer);
    }

    private static Slice decompressLZO(Slice input, int uncompressedSize, @Nullable byte[] reusableBuffer)
    {
        return decompressFramed(new LzoDecompressor(), input, uncompressedSize, reusableBuffer);
    }

    private static Slice decompressFramed(Decompressor decompressor, Slice input, int uncompressedSize, @Nullable byte[] reusableBuffer)
    {
        long totalDecompressedCount = 0;
        // over allocate buffer which makes decompression easier
        int outputLength = uncompressedSize + SIZE_OF_LONG;
        byte[] output = outputBuffer(reusableBuffer, outputLength);
        int outputOffset = 0;
        int inputOffset = 0;
        int cumulativeUncompressedBlockLength = 0;

        while (totalDecompressedCount < uncompressedSize) {
            if (totalDecompressedCount == cumulativeUncompressedBlockLength) {
                cumulativeUncompressedBlockLength += Integer.reverseBytes(input.getInt(inputOffset));
                inputOffset += SIZE_OF_INT;
            }
            int compressedChunkLength = Integer.reverseBytes(input.getInt(inputOffset));
            inputOffset += SIZE_OF_INT;
            int decompressionSize = decompress(decompressor, input, inputOffset, compressedChunkLength, output, outputOffset, outputLength - outputOffset);
            totalDecompressedCount += decompressionSize;
            outputOffset += decompressionSize;
            inputOffset += compressedChunkLength;
        }
        checkArgument(outputOffset == uncompressedSize);
        return wrappedBuffer(output, 0, uncompressedSize);
    }

    private static int decompress(Decompressor decompressor, Slice input, int inputOffset, int inputLength, byte[] output, int outputOffset, int maxOutputLength)
    {
        byte[] byteArray = input.byteArray();
        int byteArrayOffset = inputOffset + input.byteArrayOffset();
        return decompressor.decompress(byteArray, byteArrayOffset, inputLength, output, outputOffset, maxOutputLength);
    }
}
