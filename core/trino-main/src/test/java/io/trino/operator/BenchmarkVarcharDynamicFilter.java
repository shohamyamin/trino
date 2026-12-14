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

import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.columnar.ColumnarFilter;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.planner.Symbol;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.util.Random;
import java.util.concurrent.TimeUnit;

import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;

@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(1)
@Warmup(iterations = 3, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 5, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@BenchmarkMode(Mode.AverageTime)
public class BenchmarkVarcharDynamicFilter
{
    private static final int PROBE_ROWS = 8192;

    @Param("50000")
    private int distinctValues;

    @Param({"false", "true"})
    private boolean commonPrefix;

    private JoinDomainBuilder builder;
    private ColumnarFilter filter;
    private ConnectorSession session;
    private SourcePage page;
    private int[] outputPositions;

    @Setup
    public void setup()
    {
        Random random = new Random(42);
        String prefix = commonPrefix ? "catalog/warehouse/partition/" : "";
        BlockBuilder keys = VARCHAR.createBlockBuilder(null, distinctValues);
        String[] values = new String[distinctValues * 2];
        for (int i = 0; i < values.length; i++) {
            values[i] = prefix + Long.toUnsignedString(random.nextLong(), 36) + "-" + i;
            if (i < distinctValues) {
                VARCHAR.writeString(keys, values[i]);
            }
        }
        builder = new JoinDomainBuilder(VARCHAR, distinctValues, DataSize.ofBytes(Long.MAX_VALUE), false, () -> {}, new TypeOperators());
        builder.add(keys.build());

        Symbol key = new Symbol(VARCHAR, "key");
        filter = new ColumnarFilterCompiler(PLANNER_CONTEXT, 0)
                .generateInSetDynamicFilter(SQL_STANDARD, key.toSymbolReference(), builder.build().getValues().getDiscreteSet(), ImmutableMap.of(key, 0))
                .orElseThrow()
                .get();
        session = testSessionBuilder().build().toConnectorSession();
        BlockBuilder probe = VARCHAR.createBlockBuilder(null, PROBE_ROWS);
        for (int i = 0; i < PROBE_ROWS; i++) {
            VARCHAR.writeString(probe, values[random.nextInt(values.length)]);
        }
        page = SourcePage.create(probe.build());
        outputPositions = new int[PROBE_ROWS];
    }

    @Benchmark
    public Domain build()
    {
        return builder.build();
    }

    @Benchmark
    public int probe()
    {
        return filter.filterPositionsRange(session, outputPositions, 0, PROBE_ROWS, page);
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkVarcharDynamicFilter.class).run();
    }
}
