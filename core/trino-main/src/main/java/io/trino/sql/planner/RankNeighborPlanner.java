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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ConnectorName;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.sql.analyzer.Analysis;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.tree.AliasedRelation;
import io.trino.sql.tree.Join;
import io.trino.sql.tree.QualifiedName;
import io.trino.sql.tree.Query;
import io.trino.sql.tree.QuerySpecification;
import io.trino.sql.tree.Relation;
import io.trino.sql.tree.SimpleGroupBy;
import io.trino.sql.tree.Table;
import jakarta.annotation.Nullable;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;
import static io.trino.sql.util.AstUtils.preOrder;

/**
 * Recognizes joins of three references to one ranked WITH query before projection pruning
 * loses the correspondence between their outputs. With one group per (partition, ordering)
 * tuple, rank has no ties or gaps, so its neighbors are exactly the adjacent rows.
 */
record RankNeighborPlanner(Analysis analysis, Metadata metadata, Session session, PlanNodeIdAllocator idAllocator, SymbolAllocator symbolAllocator)
{
    private static final ConnectorName ICEBERG = new ConnectorName("iceberg");

    public PlanNode rewrite(QuerySpecification node, FilterNode filter)
    {
        if (!(filter.getSource() instanceof JoinNode join) || !join.isCrossJoin() ||
                !(join.getLeft() instanceof JoinNode left) || !left.isCrossJoin() ||
                !(node.getFrom().orElse(null) instanceof Join from) ||
                !(from.getLeft() instanceof Join first)) {
            return filter;
        }

        Query query = namedQuery(first.getLeft());
        if (query == null || query != namedQuery(first.getRight()) || query != namedQuery(from.getRight()) ||
                analysis.isExpandableQuery(query) || query.getWith().isPresent() ||
                !(query.getQueryBody() instanceof QuerySpecification body) ||
                body.getFrom().isEmpty() || body.getGroupBy().isEmpty() ||
                body.getGroupBy().get().getGroupingElements().stream().anyMatch(element -> !(element instanceof SimpleGroupBy)) ||
                !hasOnlyLocalColumns(body)) {
            return filter;
        }

        PlanNode center = left.getLeft();
        List<Symbol> previous = left.getRight().getOutputSymbols();
        List<Symbol> next = join.getRight().getOutputSymbols();
        Optional<WindowNode> rank = matchRank(center, body.getFrom().get());
        if (rank.isEmpty() || !matchesNeighbors(filter.getPredicate(), rank.get(), center.getOutputSymbols(), previous, next) ||
                matchRank(left.getRight(), body.getFrom().get()).isEmpty() || matchRank(join.getRight(), body.getFrom().get()).isEmpty()) {
            return filter;
        }
        return planNeighbors(filter, rank.get(), center, previous, next);
    }

    private PlanNode planNeighbors(FilterNode filter, WindowNode rank, PlanNode center, List<Symbol> previous, List<Symbol> next)
    {
        // A null payload (or ordering key) does not imply a missing neighbor.
        Symbol present = symbolAllocator.newSymbol("present", BOOLEAN);
        Symbol hasPrevious = symbolAllocator.newSymbol("has_previous", BOOLEAN);
        Symbol hasNext = symbolAllocator.newSymbol("has_next", BOOLEAN);
        PlanNode source = new ProjectNode(idAllocator.getNextId(), center, Assignments.builder()
                .putIdentities(center.getOutputSymbols())
                .put(present, TRUE)
                .build());
        ImmutableMap.Builder<Symbol, WindowNode.Function> functions = ImmutableMap.builder();
        functions.put(hasPrevious, offset("lag", present));
        functions.put(hasNext, offset("lead", present));
        // Preserve the original symbols for the enclosing query. Normal pruning will remove unused offsets.
        List<Symbol> outputs = center.getOutputSymbols();
        for (int index = 0; index < outputs.size(); index++) {
            functions.put(previous.get(index), offset("lag", outputs.get(index)));
            functions.put(next.get(index), offset("lead", outputs.get(index)));
        }
        WindowNode neighbors = new WindowNode(idAllocator.getNextId(), source, rank.getSpecification(), functions.buildOrThrow(), ImmutableSet.of(), 0);
        ImmutableList.Builder<Expression> conditions = ImmutableList.builder();
        conditions.add(hasPrevious.toSymbolReference(), hasNext.toSymbolReference());
        for (Symbol key : rank.getPartitionBy()) {
            conditions.add(not(metadata, getCharVarcharCoercion(session), new IsNull(key.toSymbolReference())));
        }
        return new ProjectNode(idAllocator.getNextId(), new FilterNode(filter.getId(), neighbors, and(conditions.build())), Assignments.identity(filter.getOutputSymbols()));
    }

    private WindowNode.Function offset(String name, Symbol input)
    {
        ResolvedFunction function = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), name, ImmutableList.of(input.type()));
        return new WindowNode.Function(function, ImmutableList.of(input.toSymbolReference()), Optional.empty(), DEFAULT_FRAME, false, false);
    }

    @Nullable
    private Query namedQuery(Relation relation)
    {
        if (unaliased(relation) instanceof Table table && analysis.getRowFilters(table).isEmpty() && analysis.getColumnMasks(table).isEmpty()) {
            return analysis.getNamedQuery(table);
        }
        return null;
    }

    private static Relation unaliased(Relation relation)
    {
        return relation instanceof AliasedRelation aliased ? aliased.getRelation() : relation;
    }

    private boolean hasOnlyLocalColumns(QuerySpecification body)
    {
        return preOrder(body)
                .filter(io.trino.sql.tree.Expression.class::isInstance)
                .map(io.trino.sql.tree.Expression.class::cast)
                .filter(analysis::isColumnReference)
                .map(analysis::getResolvedField)
                .allMatch(field -> field.isLocal() && !field.getField().isHidden());
    }

    private Optional<WindowNode> matchRank(PlanNode plan, Relation from)
    {
        if (!(skipIdentities(plan) instanceof WindowNode outer) ||
                !(skipIdentities(outer.getSource()) instanceof WindowNode inner) ||
                !(skipIdentities(inner.getSource()) instanceof AggregationNode groups) ||
                groups.getGroupingSetCount() != 1 || groups.getAggregations().size() != 1) {
            return Optional.empty();
        }
        WindowNode rank = outer.getOrderingScheme().isPresent() ? outer : inner;
        WindowNode average = rank == outer ? inner : outer;
        if (!isWindow(rank, "rank", ImmutableList.of()) || rank.getOrderingScheme().isEmpty() || rank.getPartitionBy().isEmpty() ||
                !isWindow(average, "avg", ImmutableList.of(getOnlyElement(groups.getAggregations().keySet()).toSymbolReference())) ||
                average.getOrderingScheme().isPresent() || !groups.getGroupingKeys().containsAll(average.getPartitionBy())) {
            return Optional.empty();
        }
        Set<Symbol> keys = new HashSet<>(rank.getPartitionBy());
        keys.addAll(rank.getOrderingScheme().get().orderBy());
        if (!keys.equals(ImmutableSet.copyOf(groups.getGroupingKeys())) || !plan.getOutputSymbols().containsAll(keys) ||
                keys.stream().anyMatch(key -> !isExact(key.type()))) {
            return Optional.empty();
        }

        AggregationNode.Aggregation sum = getOnlyElement(groups.getAggregations().values());
        if (!sum.getResolvedFunction().name().equals(builtinFunctionName("sum")) || !sum.getResolvedFunction().deterministic() ||
                sum.isDistinct() || sum.getFilter().isPresent() || sum.getMask().isPresent() || sum.getOrderingScheme().isPresent() ||
                sum.getArguments().size() != 1 || !(sum.getArguments().getFirst() instanceof Reference input) ||
                !(input.type() instanceof DecimalType decimal) || !decimal.isShort()) {
            return Optional.empty();
        }

        PlanNode source = groups.getSource();
        while (source instanceof ProjectNode project && project.getAssignments().expressions().stream().allMatch(Reference.class::isInstance)) {
            source = project.getSource();
        }
        if (source instanceof FilterNode filter && isSafePredicate(filter.getPredicate())) {
            source = filter.getSource();
        }
        if (!isSnapshotInput(from, source)) {
            return Optional.empty();
        }
        return Optional.of(rank);
    }

    private static PlanNode skipIdentities(PlanNode node)
    {
        while (node instanceof ProjectNode project && project.isIdentity()) {
            node = project.getSource();
        }
        return node;
    }

    private static boolean isWindow(WindowNode window, String name, List<Expression> arguments)
    {
        if (window.getWindowFunctions().size() != 1) {
            return false;
        }
        WindowNode.Function function = getOnlyElement(window.getWindowFunctions().values());
        return function.getResolvedFunction().name().equals(builtinFunctionName(name)) && function.getResolvedFunction().deterministic() &&
                function.getArguments().equals(arguments) && function.getFrame().equals(DEFAULT_FRAME) &&
                function.getOrderingScheme().isEmpty() && !function.isDistinct() && !function.isIgnoreNulls();
    }

    private boolean isSnapshotInput(Relation relation, PlanNode node)
    {
        if (relation instanceof Join join && node instanceof JoinNode joinNode && joinNode.isCrossJoin()) {
            return isSnapshotInput(join.getLeft(), joinNode.getLeft()) && isSnapshotInput(join.getRight(), joinNode.getRight());
        }
        if (!(unaliased(relation) instanceof Table table) || !(node instanceof TableScanNode scan) || scan.isUpdateTarget() ||
                table.getBranch().isPresent() || table.getQueryPeriod().isPresent() ||
                analysis.getNamedQuery(table) != null || analysis.getMaterializedViewStorageTableFields(table) != null ||
                !analysis.getRowFilters(table).isEmpty() || !analysis.getColumnMasks(table).isEmpty()) {
            return false;
        }
        // An ordinary Iceberg data handle pins the snapshot (or empty table) at analysis.
        // Require the very same handle, including its transaction, in every expansion.
        TableHandle handle = scan.getTable();
        if (handle != analysis.getTableHandle(table) ||
                metadata.getCatalogInfo(session, handle.catalogHandle().getCatalogName().toString())
                        .filter(catalog -> catalog.catalogHandle().equals(handle.catalogHandle()) && catalog.connectorName().equals(ICEBERG))
                        .isEmpty()) {
            return false;
        }
        CatalogSchemaTableName name = metadata.getTableName(session, handle);
        return !name.getSchemaTableName().getTableName().contains("$") &&
                analysis.getRelationName(table).equals(QualifiedName.of(name.getCatalogName(), name.getSchemaTableName().getSchemaName(), name.getSchemaTableName().getTableName()));
    }

    private static boolean isExact(Type type)
    {
        return type.equals(INTEGER) || type.equals(BIGINT) || type instanceof VarcharType || type instanceof DecimalType;
    }

    private static boolean isSafePredicate(Expression expression)
    {
        if (expression instanceof Logical logical) {
            return logical.terms().stream().allMatch(RankNeighborPlanner::isSafePredicate);
        }
        Comparison comparison = matchComparison(expression);
        return comparison != null && isSafeOperand(comparison.left()) && isSafeOperand(comparison.right());
    }

    private static boolean isSafeOperand(Expression expression)
    {
        if (expression instanceof Reference || expression instanceof Constant) {
            return isExact(expression.type());
        }
        if (expression instanceof Cast cast && cast.type().equals(BIGINT) && cast.expression().type().equals(INTEGER)) {
            return isSafeOperand(cast.expression());
        }
        // Permit simple integer constant arithmetic only when it cannot overflow.
        if (expression instanceof Call call && call.type().equals(INTEGER) && call.arguments().size() == 2 &&
                call.arguments().getFirst() instanceof Constant(Type leftType, Long left) && leftType.equals(INTEGER) &&
                call.arguments().getLast() instanceof Constant(Type rightType, Long right) && rightType.equals(INTEGER)) {
            if (call.function().name().equals(builtinFunctionName(ADD))) {
                return left + right == (int) (left + right);
            }
            if (call.function().name().equals(builtinFunctionName(SUBTRACT))) {
                return left - right == (int) (left - right);
            }
        }
        return false;
    }

    private static boolean matchesNeighbors(Expression predicate, WindowNode rank, List<Symbol> center, List<Symbol> previous, List<Symbol> next)
    {
        int rankIndex = center.indexOf(getOnlyElement(rank.getCreatedSymbols()));
        if (rankIndex < 0 || center.size() != previous.size() || center.size() != next.size()) {
            return false;
        }
        Set<Comparison.Equal> expected = new HashSet<>();
        for (Symbol key : rank.getPartitionBy()) {
            int index = center.indexOf(key);
            if (index < 0) {
                return false;
            }
            expected.add(new Comparison.Equal(key.toSymbolReference(), previous.get(index).toSymbolReference()));
            expected.add(new Comparison.Equal(key.toSymbolReference(), next.get(index).toSymbolReference()));
        }
        boolean foundPrevious = false;
        boolean foundNext = false;
        for (Expression term : extractConjuncts(predicate)) {
            if (!(matchComparison(term) instanceof Comparison.Equal equality)) {
                return false;
            }
            if (expected.remove(equality)) {
                continue;
            }
            if (!equality.left().equals(center.get(rankIndex).toSymbolReference())) {
                return false;
            }
            if (!foundPrevious && isOffset(equality.right(), ADD, previous.get(rankIndex))) {
                foundPrevious = true;
            }
            else if (!foundNext && isOffset(equality.right(), SUBTRACT, next.get(rankIndex))) {
                foundNext = true;
            }
            else {
                return false;
            }
        }
        return expected.isEmpty() && foundPrevious && foundNext;
    }

    private static boolean isOffset(Expression expression, OperatorType operator, Symbol rank)
    {
        return expression instanceof Call call && call.function().name().equals(builtinFunctionName(operator)) &&
                call.arguments().getFirst().equals(rank.toSymbolReference()) &&
                (call.arguments().getLast().equals(new Constant(BIGINT, 1L)) ||
                        call.arguments().getLast().equals(new Cast(new Constant(INTEGER, 1L), BIGINT)));
    }
}
