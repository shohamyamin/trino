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

import io.trino.connector.CatalogHandle;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.Optional;

import static io.trino.SystemSessionProperties.isAllowPushdownIntoConnectors;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static java.util.Objects.requireNonNull;

public class RemoveEmptyTableScans
        implements PlanOptimizer
{
    private final Metadata metadata;

    public RemoveEmptyTableScans(Metadata metadata)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
    }

    @Override
    public PlanNode optimize(PlanNode plan, Context context)
    {
        // Check the entire plan before rewriting any branch. In particular, scans in a
        // write or refresh can have additional responsibilities beyond returning rows.
        if (!isAllowPushdownIntoConnectors(context.session()) ||
                !(plan instanceof OutputNode output) ||
                searchFrom(output.getSource()).where(node -> !isSupported(node)).matches()) {
            return plan;
        }

        return SimplePlanRewriter.rewriteWith(new SimplePlanRewriter<Void>()
        {
            @Override
            public PlanNode visitTableScan(TableScanNode node, RewriteContext<Void> rewriteContext)
            {
                if (!node.getEnforcedConstraint().isAll()) {
                    return node;
                }

                // Only Iceberg currently benefits from an unconstrained probe. The connector
                // name limits the cost of probing, not the proof required for removal.
                CatalogHandle catalog = node.getTable().catalogHandle();
                if (metadata.getCatalogInfo(context.session(), catalog.getCatalogName().toString())
                        .filter(info -> info.catalogHandle().equals(catalog) && info.connectorName().toString().equals("iceberg"))
                        .isEmpty()) {
                    return node;
                }

                Optional<ConstraintApplicationResult<TableHandle>> result = metadata.applyFilter(context.session(), node.getTable(), Constraint.alwaysTrue());
                if (result.isEmpty() || !metadata.getTableProperties(context.session(), result.get().getHandle()).getPredicate().isNone()) {
                    return node;
                }

                // The final TableScanValidator will no longer see this scan.
                metadata.validateScan(context.session(), node.getTable());
                return new ValuesNode(node.getId(), node.getOutputSymbols());
            }
        }, plan);
    }

    private static boolean isSupported(PlanNode node)
    {
        return node instanceof ProjectNode ||
                node instanceof UnionNode ||
                node instanceof ValuesNode ||
                (node instanceof AggregationNode aggregation && aggregation.hasSingleGlobalAggregation()) ||
                (node instanceof TableScanNode scan && !scan.isUpdateTarget());
    }
}
