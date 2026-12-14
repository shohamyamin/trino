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
import io.trino.metadata.CatalogInfo;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TableProperties;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorName;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.expression.Constant;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.planner.EffectivePredicateExtractor;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.TestingMetadata.TestingTableHandle;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.metadata.CatalogStatus.OPERATIONAL;
import static io.trino.spi.StandardErrorCode.QUERY_REJECTED;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.planner.TestingPlannerContext.plannerContextBuilder;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRemoveEmptyTableScans
{
    private final PlanNodeIdAllocator ids = new PlanNodeIdAllocator();
    private final TableScanNode scan = new TableScanNode(ids.getNextId(), TEST_TABLE_HANDLE, ImmutableList.of(), ImmutableMap.of(), TupleDomain.all(), Optional.empty(), false, Optional.empty());
    private final OutputNode output = new OutputNode(ids.getNextId(), scan, ImmutableList.of(), ImmutableList.of());
    private final PlanOptimizer.Context context = new PlanOptimizer.Context(
            TEST_SESSION,
            emptySymbolAllocator(),
            ids,
            WarningCollector.NOOP,
            createPlanOptimizersStatsCollector(),
            _ -> TableStatistics.empty(),
            RuntimeInfoProvider.noImplementation());

    @Test
    public void testValidateBeforeRemoval()
    {
        RemoveEmptyTableScans optimizer = new RemoveEmptyTableScans(new ProbeMetadata()
        {
            @Override
            public void validateScan(Session session, TableHandle table)
            {
                assertThat(table).isSameAs(TEST_TABLE_HANDLE);
                throw new TrinoException(QUERY_REJECTED, "Scan prohibited");
            }
        });
        assertTrinoExceptionThrownBy(() -> optimizer.optimize(output, context))
                .hasErrorCode(QUERY_REJECTED)
                .hasMessage("Scan prohibited");
    }

    @Test
    public void testRequiresProofOnReturnedHandle()
    {
        RemoveEmptyTableScans optimizer = new RemoveEmptyTableScans(new ProbeMetadata()
        {
            @Override
            public TableProperties getTableProperties(Session session, TableHandle handle)
            {
                assertThat(handle).isNotEqualTo(TEST_TABLE_HANDLE);
                return new TableProperties(handle.catalogHandle(), handle.transaction(), new ConnectorTableProperties());
            }
        });
        assertThat(optimizer.optimize(output, context)).isSameAs(output);
    }

    @Test
    public void testHiveEmptyPredicateInferenceWithoutProbe()
    {
        Metadata metadata = new ProbeMetadata()
        {
            @Override
            public Optional<CatalogInfo> getCatalogInfo(Session session, String catalogName)
            {
                return Optional.of(new CatalogInfo(catalogName, TEST_CATALOG_HANDLE, new ConnectorName("hive"), OPERATIONAL));
            }

            @Override
            public Optional<ConstraintApplicationResult<TableHandle>> applyFilter(Session session, TableHandle table, Constraint constraint)
            {
                throw new AssertionError("Unexpected probe");
            }
        };
        EffectivePredicateExtractor extractor = new EffectivePredicateExtractor(plannerContextBuilder().withMetadata(metadata).build(), true);
        assertThat(extractor.extract(TEST_SESSION, emptySymbolAllocator(), scan)).isEqualTo(FALSE);
        assertThat(new RemoveEmptyTableScans(metadata).optimize(output, context)).isSameAs(output);
    }

    private static class ProbeMetadata
            extends AbstractMockMetadata
    {
        @Override
        public Optional<CatalogInfo> getCatalogInfo(Session session, String catalogName)
        {
            return Optional.of(new CatalogInfo(catalogName, TEST_CATALOG_HANDLE, new ConnectorName("iceberg"), OPERATIONAL));
        }

        @Override
        public Optional<ConstraintApplicationResult<TableHandle>> applyFilter(Session session, TableHandle table, Constraint constraint)
        {
            assertThat(constraint).isSameAs(Constraint.alwaysTrue());
            return Optional.of(new ConstraintApplicationResult<>(table.withConnectorHandle(new TestingTableHandle()), TupleDomain.all(), Constant.TRUE, false));
        }

        @Override
        public TableProperties getTableProperties(Session session, TableHandle handle)
        {
            return new TableProperties(
                    handle.catalogHandle(),
                    handle.transaction(),
                    new ConnectorTableProperties(TupleDomain.none(), Optional.empty(), Optional.empty(), ImmutableList.of()));
        }
    }
}
