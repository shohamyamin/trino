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
import io.trino.operator.table.RecursiveStep;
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

import static io.trino.SystemSessionProperties.getExecutionPolicy;
import static io.trino.SystemSessionProperties.getJoinDistributionType;
import static io.trino.SystemSessionProperties.getJoinMaxBroadcastTableSize;
import static io.trino.SystemSessionProperties.getMaxRecursionDepth;
import static io.trino.SystemSessionProperties.getQueryMaxMemory;
import static io.trino.SystemSessionProperties.getQueryMaxMemoryPerNode;
import static io.trino.SystemSessionProperties.getQueryMaxTotalMemory;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.isEnableStatsCalculator;
import static io.trino.SystemSessionProperties.isForceSpillingOperator;
import static io.trino.SystemSessionProperties.isIgnoreStatsCalculatorFailures;
import static io.trino.SystemSessionProperties.isSpillEnabled;
import static io.trino.SystemSessionProperties.resourceOvercommit;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.metadata.OperatorNameUtil.mangleOperatorName;
import static io.trino.operator.RetryPolicy.NONE;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.AUTOMATIC;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static java.lang.Math.min;

record RecursiveStepPlanner(NodeAndMappings anchor, NodeAndMappings edge, CatalogHandle catalog, GlobalSystemTransactionHandle transaction)
{
    // (id, id, parent, 0) UNION ALL (start, id, parent, hops + 1) over previous.parent = id.
    public static Optional<RecursiveStepPlanner> match(
            Union union,
            RelationPlan anchor,
            RelationPlan step,
            Analysis analysis,
            Metadata metadata,
            Session session)
    {
        if (anchor.getFieldMappings().size() != 4 || step.getFieldMappings().size() != 4 ||
                !anchor.getFieldMappings().stream().allMatch(symbol -> symbol.type().equals(INTEGER)) ||
                !step.getFieldMappings().stream().allMatch(symbol -> symbol.type().equals(INTEGER)) ||
                !(union.getRelations().getFirst() instanceof QuerySpecification base) ||
                !(union.getRelations().getLast() instanceof QuerySpecification recursive) ||
                !(recursive.getFrom().orElse(null) instanceof Join relation) ||
                !isDirectTable(base.getFrom().orElse(null), analysis) ||
                !isDirectTable(relation.getRight(), analysis)) {
            return Optional.empty();
        }

        if (!(source(anchor.getRoot()) instanceof FilterNode filter) ||
                !(filter.getSource() instanceof TableScanNode roots) ||
                !(matchComparison(filter.getPredicate()) instanceof Comparison.LessThanOrEqual(Constant value, Reference column)) ||
                !value.type().equals(INTEGER) || !column.type().equals(INTEGER) ||
                !roots.getAssignments().containsKey(Symbol.from(column)) ||
                !(output(anchor, 0) instanceof Reference id) ||
                !output(anchor, 1).equals(id) ||
                !(output(anchor, 2) instanceof Reference parent) ||
                id.equals(parent) ||
                !roots.getAssignments().containsKey(Symbol.from(id)) ||
                !roots.getAssignments().containsKey(Symbol.from(parent)) ||
                !output(anchor, 3).equals(new Constant(INTEGER, 0L))) {
            return Optional.empty();
        }

        if (!(source(step.getRoot()) instanceof JoinNode join) ||
                join.getType() != INNER || join.getCriteria().size() != 1 || join.getFilter().isPresent() ||
                !isRecursiveInput(join.getLeft(), anchor.getRoot()) ||
                !(source(join.getRight()) instanceof TableScanNode edges) ||
                !edges.getTable().equals(roots.getTable()) ||
                !output(step, 0).equals(anchor.getSymbol(0).toSymbolReference()) ||
                !(output(step, 1) instanceof Reference edgeId) ||
                !(output(step, 2) instanceof Reference edgeParent) ||
                !roots.getAssignments().get(Symbol.from(id)).equals(edges.getAssignments().get(Symbol.from(edgeId))) ||
                !roots.getAssignments().get(Symbol.from(parent)).equals(edges.getAssignments().get(Symbol.from(edgeParent))) ||
                !(output(step, 3) instanceof Call add) ||
                !add.function().name().equals(builtinFunctionName(mangleOperatorName(ADD))) ||
                !add.arguments().equals(ImmutableList.of(anchor.getSymbol(3).toSymbolReference(), new Constant(INTEGER, 1L)))) {
            return Optional.empty();
        }

        JoinNode.EquiJoinClause clause = join.getCriteria().getFirst();
        if (!clause.getLeft().equals(anchor.getSymbol(2)) ||
                !clause.getRight().equals(Symbol.from(edgeId)) ||
                !fitsInMemory(roots.getTable(), metadata, session)) {
            return Optional.empty();
        }

        return metadata.getCatalogHandle(session, GlobalSystemConnector.NAME)
                .map(catalog -> new RecursiveStepPlanner(
                        new NodeAndMappings(filter, ImmutableList.of(Symbol.from(id), Symbol.from(parent))),
                        new NodeAndMappings(edges, ImmutableList.of(Symbol.from(edgeId), Symbol.from(edgeParent))),
                        catalog,
                        new GlobalSystemTransactionHandle(session.getRequiredTransactionId())));
    }

    public NodeAndMappings plan(int depth, SymbolAllocator symbols, PlanNodeIdAllocator ids)
    {
        Symbol step = symbols.newSymbol("step", INTEGER);
        Symbol id = symbols.newSymbol("id", INTEGER);
        Symbol parent = symbols.newSymbol("parent", INTEGER);
        List<Symbol> inputs = ImmutableList.of(step, id, parent);
        ImmutableList.Builder<PlanNode> sources = ImmutableList.builder();
        ImmutableListMultimap.Builder<Symbol, Symbol> mapping = ImmutableListMultimap.builder();
        for (int i = 0; i <= depth; i++) {
            // Each occurrence gets a fresh scan, even for connectors without repeatable reads.
            NodeAndMappings source = i == 0 ? anchor : edge;
            NodeAndMappings copy = PlanCopier.copyPlan(source.getNode(), source.getFields(), symbols, ids);
            Symbol tag = symbols.newSymbol(step);
            sources.add(new ProjectNode(ids.getNextId(), copy.getNode(), Assignments.builder()
                    .put(tag, new Constant(INTEGER, (long) i))
                    .putIdentities(copy.getFields())
                    .build()));
            mapping.put(step, tag);
            mapping.put(id, copy.getFields().get(0));
            mapping.put(parent, copy.getFields().get(1));
        }

        UnionNode input = new UnionNode(ids.getNextId(), sources.build(), mapping.build(), inputs);
        List<Symbol> outputs = ImmutableList.of(symbols.newSymbol("start", INTEGER), symbols.newSymbol(id), symbols.newSymbol(parent));
        TableFunctionNode traversal = new TableFunctionNode(
                ids.getNextId(),
                "$recursive_step",
                catalog,
                ImmutableMap.of("$input", TableArgument.builder().rowType(RowType.anonymous(ImmutableList.of(INTEGER, INTEGER, INTEGER))).build()),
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
                new TableFunctionHandle(catalog, new RecursiveStep.Handle(depth), transaction));
        Symbol hops = symbols.newSymbol("hops", INTEGER);
        ProjectNode result = new ProjectNode(ids.getNextId(), traversal, Assignments.builder()
                .putIdentities(outputs)
                .put(hops, new Constant(INTEGER, (long) depth))
                .build());
        return new NodeAndMappings(result, result.getOutputSymbols());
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

    private static boolean fitsInMemory(TableHandle table, Metadata metadata, Session session)
    {
        // A gathered set processor cannot spill or repartition a large input on retry.
        if (isSpillEnabled(session) || isForceSpillingOperator(session) ||
                getRetryPolicy(session) != NONE || resourceOvercommit(session) ||
                getJoinDistributionType(session) != AUTOMATIC || !getExecutionPolicy(session).equals("phased") ||
                !isEnableStatsCalculator(session)) {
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
        if (rowCount.isUnknown() || rowCount.getValue() <= 0 || rowCount.getValue() > RecursiveStep.MAX_INDEX_KEYS) {
            return false;
        }
        double depth = getMaxRecursionDepth(session);
        double largestInput = rowCount.getValue() * (depth + 1);
        double totalRows = rowCount.getValue() * depth * (depth + 3) / 2;
        // Estimate all branches together. Allow 32 bytes per row each for PagesIndex, the
        // nullable id arrays and the links / hash index, including spare capacity. Budget
        // initial buffers even for tiny estimates, and leave half the limit for estimation
        // error, the convergence joins and the rest of the plan.
        double bytesPerRow = 3 * 32;
        double memoryBytes = depth * 1024 * 1024 + totalRows * bytesPerRow;
        long limit = min(getQueryMaxMemoryPerNode(session).toBytes(), min(getQueryMaxMemory(session).toBytes(), getQueryMaxTotalMemory(session).toBytes()));
        return largestInput < 2_000_000_000 &&
                largestInput * bytesPerRow <= getJoinMaxBroadcastTableSize(session).toBytes() &&
                memoryBytes <= limit / 2;
    }
}
