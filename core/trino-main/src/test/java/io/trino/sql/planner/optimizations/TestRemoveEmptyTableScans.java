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
package io.trino.sql.planner.optimizations;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.execution.warnings.WarningCollector;
import io.trino.metadata.AbstractMockMetadata;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TableProperties;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.TableScanNode;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.spi.StandardErrorCode.QUERY_REJECTED;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;

public class TestRemoveEmptyTableScans
{
    @Test
    public void testValidateBeforeRemoval()
    {
        RemoveEmptyTableScans optimizer = new RemoveEmptyTableScans(new AbstractMockMetadata()
        {
            @Override
            public TableProperties getTableProperties(Session session, TableHandle handle)
            {
                return new TableProperties(
                        handle.catalogHandle(),
                        handle.transaction(),
                        new ConnectorTableProperties(TupleDomain.none(), Optional.empty(), Optional.empty(), ImmutableList.of()));
            }

            @Override
            public void validateScan(Session session, TableHandle table)
            {
                throw new TrinoException(QUERY_REJECTED, "Scan prohibited");
            }
        });
        PlanNodeIdAllocator ids = new PlanNodeIdAllocator();
        TableScanNode scan = new TableScanNode(ids.getNextId(), TEST_TABLE_HANDLE, ImmutableList.of(), ImmutableMap.of(), TupleDomain.all(), Optional.empty(), false, Optional.empty());
        OutputNode output = new OutputNode(ids.getNextId(), scan, ImmutableList.of(), ImmutableList.of());
        PlanOptimizer.Context context = new PlanOptimizer.Context(
                TEST_SESSION,
                emptySymbolAllocator(),
                ids,
                WarningCollector.NOOP,
                createPlanOptimizersStatsCollector(),
                _ -> TableStatistics.empty(),
                RuntimeInfoProvider.noImplementation());
        assertTrinoExceptionThrownBy(() -> optimizer.optimize(output, context))
                .hasErrorCode(QUERY_REJECTED)
                .hasMessage("Scan prohibited");
    }
}
