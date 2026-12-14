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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.CatalogHandle;
import io.trino.connector.system.GlobalSystemConnector;
import io.trino.connector.system.GlobalSystemTransactionHandle;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableFunctionHandle;
import io.trino.metadata.TableHandle;
import io.trino.operator.table.RecursiveTraversal;
import io.trino.spi.connector.ConnectorName;
import io.trino.spi.function.table.TableArgument;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.type.RowType;
import io.trino.sql.analyzer.Analysis;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableFunctionNode;
import io.trino.sql.planner.plan.TableFunctionNode.PassThroughSpecification;
import io.trino.sql.planner.plan.TableFunctionNode.TableArgumentProperties;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.tree.AliasedRelation;
import io.trino.sql.tree.Join;
import io.trino.sql.tree.QuerySpecification;
import io.trino.sql.tree.Relation;
import io.trino.sql.tree.Table;
import io.trino.sql.tree.Union;

import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getJoinMaxBroadcastTableSize;
import static io.trino.SystemSessionProperties.getMaxRecursionDepth;
import static io.trino.SystemSessionProperties.getQueryMaxMemory;
import static io.trino.SystemSessionProperties.getQueryMaxMemoryPerNode;
import static io.trino.SystemSessionProperties.isEnableStatsCalculator;
import static io.trino.SystemSessionProperties.isIgnoreStatsCalculatorFailures;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.metadata.OperatorNameUtil.mangleOperatorName;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static java.lang.Math.min;

final class RecursiveTraversalPlanner
{
    private RecursiveTraversalPlanner() {}

    // Match (id, id, 0) UNION ALL (root, child, depth + 1) over parent = id.
    public static Optional<RelationPlan> tryPlan(
            Union union,
            RelationPlan anchor,
            RelationPlan step,
            Analysis analysis,
            Metadata metadata,
            Session session,
            SymbolAllocator symbols,
            PlanNodeIdAllocator ids)
    {
        if (anchor.getFieldMappings().size() != 3 ||
                !anchor.getFieldMappings().stream().allMatch(symbol -> symbol.type().equals(INTEGER)) ||
                !(union.getRelations().getFirst() instanceof QuerySpecification base) ||
                !(union.getRelations().getLast() instanceof QuerySpecification recursive) ||
                !(recursive.getFrom().orElse(null) instanceof Join relation) ||
                !isDirectTable(base.getFrom().orElse(null), analysis) ||
                !isDirectTable(relation.getRight(), analysis)) {
            return Optional.empty();
        }

        if (!(source(anchor.getRoot()) instanceof FilterNode filter) ||
                !(filter.getSource() instanceof TableScanNode roots) ||
                !(matchComparison(filter.getPredicate()) instanceof Comparison.Equal(Reference column, Constant value)) ||
                !roots.getAssignments().containsKey(Symbol.from(column)) ||
                !column.type().equals(INTEGER) || !value.type().equals(INTEGER) ||
                !(output(anchor, 0) instanceof Reference id) ||
                !roots.getAssignments().containsKey(Symbol.from(id)) ||
                !output(anchor, 1).equals(id) ||
                !output(anchor, 2).equals(new Constant(INTEGER, 0L))) {
            return Optional.empty();
        }

        if (!(source(step.getRoot()) instanceof JoinNode join) ||
                join.getType() != INNER || join.getCriteria().size() != 1 || join.getFilter().isPresent() ||
                !isRecursiveInput(join.getLeft(), anchor.getRoot()) ||
                !(source(join.getRight()) instanceof TableScanNode edges) ||
                !edges.getTable().equals(roots.getTable()) ||
                !output(step, 0).equals(anchor.getSymbol(0).toSymbolReference()) ||
                !(output(step, 1) instanceof Reference child) ||
                !roots.getAssignments().get(Symbol.from(id)).equals(edges.getAssignments().get(Symbol.from(child))) ||
                !(output(step, 2) instanceof Call add) ||
                !add.function().name().equals(builtinFunctionName(mangleOperatorName(ADD))) ||
                !add.arguments().equals(ImmutableList.of(anchor.getSymbol(2).toSymbolReference(), new Constant(INTEGER, 1L)))) {
            return Optional.empty();
        }

        JoinNode.EquiJoinClause clause = join.getCriteria().getFirst();
        Symbol parent = clause.getRight();
        if (!clause.getLeft().equals(anchor.getSymbol(1)) ||
                !edges.getAssignments().containsKey(parent) ||
                !parent.type().equals(INTEGER) ||
                !isSmallSnapshot(edges.getTable(), metadata, session)) {
            return Optional.empty();
        }

        Optional<CatalogHandle> catalog = metadata.getCatalogHandle(session, GlobalSystemConnector.NAME);
        if (catalog.isEmpty()) {
            return Optional.empty();
        }

        // Keep the two authorized inputs separate: the root predicate only applies to the anchor.
        Symbol rootTag = symbols.newSymbol("is_root", BOOLEAN);
        Symbol noParent = symbols.newSymbol("parent", INTEGER);
        ProjectNode rootRows = new ProjectNode(ids.getNextId(), filter, Assignments.builder()
                .put(rootTag, TRUE)
                .put(noParent, new Constant(INTEGER, null))
                .putIdentity(Symbol.from(id))
                .build());
        Symbol edgeTag = symbols.newSymbol("is_root", BOOLEAN);
        ProjectNode edgeRows = new ProjectNode(ids.getNextId(), edges, Assignments.builder()
                .put(edgeTag, FALSE)
                .putIdentity(parent)
                .putIdentity(Symbol.from(child))
                .build());
        Symbol isRoot = symbols.newSymbol(rootTag);
        Symbol parentId = symbols.newSymbol(parent);
        Symbol nodeId = symbols.newSymbol(Symbol.from(child));
        List<Symbol> inputs = ImmutableList.of(isRoot, parentId, nodeId);
        UnionNode input = new UnionNode(
                ids.getNextId(),
                ImmutableList.of(rootRows, edgeRows),
                ImmutableListMultimap.<Symbol, Symbol>builder()
                        .putAll(isRoot, rootTag, edgeTag)
                        .putAll(parentId, noParent, parent)
                        .putAll(nodeId, Symbol.from(id), Symbol.from(child))
                        .build(),
                inputs);
        List<Symbol> outputs = anchor.getFieldMappings().stream().map(symbols::newSymbol).collect(toImmutableList());
        TableFunctionNode traversal = new TableFunctionNode(
                ids.getNextId(),
                "$recursive_traversal",
                catalog.get(),
                ImmutableMap.of("$input", TableArgument.builder().rowType(RowType.anonymous(ImmutableList.of(BOOLEAN, INTEGER, INTEGER))).build()),
                outputs,
                ImmutableList.of(input),
                ImmutableList.of(new TableArgumentProperties(
                        "$input",
                        false,
                        true,
                        new PassThroughSpecification(false, ImmutableList.of()),
                        inputs,
                        Optional.of(new DataOrganizationSpecification(ImmutableList.of(), Optional.empty())))),
                ImmutableList.of(),
                new TableFunctionHandle(catalog.get(), new RecursiveTraversal.Handle(getMaxRecursionDepth(session)), new GlobalSystemTransactionHandle(session.getRequiredTransactionId())));
        return Optional.of(new RelationPlan(traversal, anchor.getScope(), outputs, anchor.getOuterContext()));
    }

    private static boolean isDirectTable(Relation relation, Analysis analysis)
    {
        if (relation instanceof AliasedRelation alias) {
            relation = alias.getRelation();
        }
        return relation instanceof Table table &&
                analysis.getNamedQuery(table) == null &&
                analysis.getMaterializedViewStorageTableFields(table) == null &&
                analysis.getRowFilters(table).isEmpty() &&
                analysis.getColumnMasks(table).isEmpty();
    }

    private static PlanNode source(PlanNode node)
    {
        while (node instanceof ProjectNode project) {
            node = project.getSource();
        }
        return node;
    }

    private static boolean isRecursiveInput(PlanNode node, PlanNode anchor)
    {
        while (node != anchor && node instanceof ProjectNode project && project.isIdentity()) {
            node = project.getSource();
        }
        return node == anchor;
    }

    private static Expression output(RelationPlan plan, int index)
    {
        Expression expression = plan.getSymbol(index).toSymbolReference();
        PlanNode node = plan.getRoot();
        while (node instanceof ProjectNode project && expression instanceof Reference reference) {
            expression = project.getAssignments().get(Symbol.from(reference));
            node = project.getSource();
        }
        return expression;
    }

    private static boolean isSmallSnapshot(TableHandle table, Metadata metadata, Session session)
    {
        // Iceberg table handle equality includes the snapshot. Other connectors need not
        // provide repeatable reads across the scans replaced by this traversal.
        if (!isEnableStatsCalculator(session) ||
                metadata.getCatalogInfo(session, table.catalogHandle().getCatalogName().toString())
                        .filter(info -> info.catalogHandle().equals(table.catalogHandle()) && info.connectorName().equals(new ConnectorName("iceberg")))
                        .isEmpty()) {
            return false;
        }
        Estimate rowCount;
        try {
            rowCount = metadata.getTableStatistics(session, table).getRowCount();
        }
        catch (RuntimeException e) {
            if (isIgnoreStatsCalculatorFailures(session)) {
                return false;
            }
            throw e;
        }
        if (rowCount.isUnknown()) {
            return false;
        }
        double rows = rowCount.getValue();
        // Both tagged inputs can contain the entire table. Allow for nullable values,
        // PagesIndex addresses, the adjacency index and one cursor per recursion level.
        double inputBytes = 2 * rows * (1 + 2 * Integer.BYTES + 3 + Long.BYTES);
        double memoryBytes = inputBytes + rows * 64 + (double) getMaxRecursionDepth(session) * Integer.BYTES;
        return rows <= Integer.MAX_VALUE / 2 &&
                inputBytes <= getJoinMaxBroadcastTableSize(session).toBytes() &&
                memoryBytes <= min(getQueryMaxMemory(session).toBytes(), getQueryMaxMemoryPerNode(session).toBytes());
    }
}
