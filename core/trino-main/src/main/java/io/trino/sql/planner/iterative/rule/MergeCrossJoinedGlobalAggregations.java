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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.SystemSessionProperties.isMergeCrossJoinedGlobalAggregations;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrUtils.combineDisjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.AggregationNode.globalAggregation;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.Patterns.join;
import static java.util.Objects.requireNonNull;

/**
 * Merges global aggregations over the same table that are cross joined with each other,
 * e.g. uncorrelated scalar subqueries, into one aggregation that reads the table once.
 * <p>
 * Transforms
 * <pre>
 *   - CrossJoin
 *     - Aggregation (global): f(x)
 *       - Filter (p1)
 *         - TableScan (t)
 *     - Aggregation (global): g(y)
 *       - Filter (p2)
 *         - TableScan (t)
 * </pre>
 * to
 * <pre>
 *   - Aggregation (global): f(x) with mask m1, g(y) with mask m2
 *     - Project (m1 := coalesce(p1, false), m2 := coalesce(p2, false))
 *       - Filter (p1 OR p2)
 *         - TableScan (t)
 * </pre>
 * Projections of each aggregation input are evaluated only for the rows of their own filter.
 * <p>
 * The aggregations may also read joins of tables, like several scalar subqueries that count the sales of
 * different periods. They are merged when their sources are the same inner joins of the same tables, except for the
 * filter of one table scan:
 * <pre>
 *   - CrossJoin
 *     - Aggregation (global): f(x)
 *       - Join (a.k = b.k)
 *         - Filter (p1) - TableScan (a)
 *         - TableScan (b)
 *     - Aggregation (global): g(y)
 *       - Join (a.k = b.k)
 *         - Filter (p2) - TableScan (a)
 *         - TableScan (b)
 * </pre>
 * becomes one join of a filtered by {@code p1 OR p2} with b, and an aggregation with masks for p1 and p2.
 * The filters of more than one table scan must be the same, as otherwise the merged join would produce
 * combinations of rows that none of the aggregations needs.
 */
public class MergeCrossJoinedGlobalAggregations
        implements Rule<JoinNode>
{
    private static final Pattern<JoinNode> PATTERN = join()
            .matching(MergeCrossJoinedGlobalAggregations::isCrossJoin);

    private final Metadata metadata;

    public MergeCrossJoinedGlobalAggregations(Metadata metadata)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
    }

    @Override
    public Pattern<JoinNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public boolean isEnabled(Session session)
    {
        return isMergeCrossJoinedGlobalAggregations(session);
    }

    private static boolean isCrossJoin(JoinNode join)
    {
        return join.getType() == INNER &&
                join.getCriteria().isEmpty() &&
                join.getFilter().isEmpty() &&
                join.getDistributionType().isEmpty() &&
                join.getDynamicFilters().isEmpty();
    }

    @Override
    public Result apply(JoinNode join, Captures captures, Context context)
    {
        List<PlanNode> leaves = new ArrayList<>();
        collectCrossJoinLeaves(join, context.getLookup(), leaves);

        // group the aggregations whose sources are equal, except for the filter of one table scan
        List<Group> groups = new ArrayList<>();
        List<Object> order = new ArrayList<>();
        for (PlanNode leaf : leaves) {
            Optional<Member> member = toMember(leaf, context.getLookup());
            if (member.isEmpty()) {
                order.add(leaf);
                continue;
            }
            Group target = null;
            for (Group group : groups) {
                if (group.tryAdd(member.get(), context)) {
                    target = group;
                    break;
                }
            }
            if (target == null) {
                target = new Group(member.get());
                groups.add(target);
                order.add(target);
            }
        }
        if (groups.stream().allMatch(group -> group.members.size() < 2)) {
            return Result.empty();
        }

        PlanNode result = null;
        for (Object item : order) {
            PlanNode next;
            if (item instanceof Group group) {
                next = group.members.size() == 1 ? group.members.getFirst().leaf() : merge(group, context);
            }
            else {
                next = (PlanNode) item;
            }
            result = result == null ? next : crossJoin(result, next, context);
        }

        return Result.ofPlanNode(new ProjectNode(context.getIdAllocator().getNextId(), result, Assignments.identity(join.getOutputSymbols())));
    }

    private static void collectCrossJoinLeaves(PlanNode node, Lookup lookup, List<PlanNode> leaves)
    {
        PlanNode resolved = lookup.resolve(node);
        // see through projections that select columns of nested cross joins
        while (resolved instanceof ProjectNode project && project.isIdentity() && lookup.resolve(project.getSource()) instanceof JoinNode nested && isCrossJoin(nested)) {
            resolved = nested;
        }
        if (resolved instanceof JoinNode join && isCrossJoin(join)) {
            collectCrossJoinLeaves(join.getLeft(), lookup, leaves);
            collectCrossJoinLeaves(join.getRight(), lookup, leaves);
            return;
        }
        leaves.add(resolved);
    }

    private static PlanNode crossJoin(PlanNode left, PlanNode right, Context context)
    {
        return new JoinNode(
                context.getIdAllocator().getNextId(),
                INNER,
                left,
                right,
                ImmutableList.of(),
                left.getOutputSymbols(),
                right.getOutputSymbols(),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
    }

    /**
     * A global aggregation over a source: [Project] - Aggregation - [Project] - Source
     */
    private record Member(
            PlanNode leaf,
            Optional<ProjectNode> outputProject,
            AggregationNode aggregation,
            Optional<ProjectNode> inputProject,
            Source source) {}

    /**
     * The source of an aggregation: inner joins and filters over table scans. A filter directly above a table
     * scan is part of its {@link ScanSource}. Projections that only select columns are skipped.
     */
    private sealed interface Source {}

    private record ScanSource(Optional<FilterNode> filter, TableScanNode scan)
            implements Source {}

    private record JoinSource(JoinNode join, Source left, Source right)
            implements Source {}

    private record FilterSource(FilterNode filter, Source source)
            implements Source {}

    private static final int MAX_SOURCE_NODES = 32;

    private static Optional<Member> toMember(PlanNode leaf, Lookup lookup)
    {
        PlanNode node = leaf;
        Optional<ProjectNode> outputProject = Optional.empty();
        if (node instanceof ProjectNode project) {
            if (!project.getAssignments().expressions().stream().allMatch(expression -> isDeterministic(expression))) {
                return Optional.empty();
            }
            outputProject = Optional.of(project);
            node = lookup.resolve(project.getSource());
        }
        if (!(node instanceof AggregationNode aggregation) ||
                aggregation.getStep() != SINGLE ||
                !aggregation.hasSingleGlobalAggregation() ||
                aggregation.getGroupIdSymbol().isPresent() ||
                aggregation.getAggregations().isEmpty() ||
                aggregation.getAggregations().values().stream().anyMatch(function -> function.getMask().isPresent() || function.getFilter().isPresent())) {
            return Optional.empty();
        }
        node = lookup.resolve(aggregation.getSource());
        Optional<ProjectNode> inputProject = Optional.empty();
        if (node instanceof ProjectNode project && !isIdentity(project)) {
            if (!project.getAssignments().expressions().stream().allMatch(expression -> isDeterministic(expression))) {
                return Optional.empty();
            }
            inputProject = Optional.of(project);
            node = lookup.resolve(project.getSource());
        }
        int[] budget = {MAX_SOURCE_NODES};
        Optional<Source> source = toSource(node, lookup, budget);
        if (source.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new Member(leaf, outputProject, aggregation, inputProject, source.get()));
    }

    private static boolean isIdentity(ProjectNode project)
    {
        return project.getAssignments().isIdentity();
    }

    private static Optional<Source> toSource(PlanNode node, Lookup lookup, int[] budget)
    {
        PlanNode resolved = lookup.resolve(node);
        while (resolved instanceof ProjectNode project && isIdentity(project)) {
            resolved = lookup.resolve(project.getSource());
        }
        if (--budget[0] < 0) {
            return Optional.empty();
        }
        switch (resolved) {
            case TableScanNode scan -> {
                return hasUniqueColumns(scan) ? Optional.of(new ScanSource(Optional.empty(), scan)) : Optional.empty();
            }
            case FilterNode filter -> {
                if (!isDeterministic(filter.getPredicate())) {
                    return Optional.empty();
                }
                PlanNode source = lookup.resolve(filter.getSource());
                while (source instanceof ProjectNode project && isIdentity(project)) {
                    source = lookup.resolve(project.getSource());
                }
                if (source instanceof TableScanNode scan) {
                    return hasUniqueColumns(scan) ? Optional.of(new ScanSource(Optional.of(filter), scan)) : Optional.empty();
                }
                return toSource(source, lookup, budget).map(value -> new FilterSource(filter, value));
            }
            case JoinNode join -> {
                if (join.getType() != INNER ||
                        join.getDistributionType().isPresent() ||
                        !join.getDynamicFilters().isEmpty() ||
                        join.getFilter().map(filter -> !isDeterministic(filter)).orElse(false)) {
                    return Optional.empty();
                }
                Optional<Source> left = toSource(join.getLeft(), lookup, budget);
                Optional<Source> right = left.isEmpty() ? Optional.empty() : toSource(join.getRight(), lookup, budget);
                if (left.isEmpty() || right.isEmpty()) {
                    return Optional.empty();
                }
                return Optional.of(new JoinSource(join, left.get(), right.get()));
            }
            default -> {
                return Optional.empty();
            }
        }
    }

    private static boolean hasUniqueColumns(TableScanNode scan)
    {
        return scan.getAssignments().values().stream().distinct().count() == scan.getAssignments().size();
    }

    private static void collectScans(Source source, List<ScanSource> scans)
    {
        switch (source) {
            case ScanSource scan -> scans.add(scan);
            case FilterSource filter -> collectScans(filter.source(), scans);
            case JoinSource join -> {
                collectScans(join.left(), scans);
                collectScans(join.right(), scans);
            }
        }
    }

    /**
     * Aggregations with equal sources, except for the filter of at most one table scan. The sources are
     * compared in terms of the symbols of the first member. Each table scan is described by the columns
     * read by any member and the filter of each member.
     */
    private final class Group
    {
        private final List<Member> members = new ArrayList<>();
        private final List<ScanSource> leaves = new ArrayList<>();
        private final List<Map<ColumnHandle, Symbol>> leafColumns = new ArrayList<>();
        private final List<List<TableScanNode>> leafScans = new ArrayList<>();
        private final List<List<Expression>> leafPredicates = new ArrayList<>();
        private final List<Map<Symbol, Symbol>> mappings = new ArrayList<>();

        private Group(Member first)
        {
            members.add(first);
            collectScans(first.source(), leaves);
            Map<Symbol, Symbol> mapping = new HashMap<>();
            for (ScanSource leaf : leaves) {
                Map<ColumnHandle, Symbol> columns = new LinkedHashMap<>();
                leaf.scan().getAssignments().forEach((symbol, column) -> {
                    columns.put(column, symbol);
                    mapping.put(symbol, symbol);
                });
                leafColumns.add(columns);
                leafScans.add(new ArrayList<>(ImmutableList.of(leaf.scan())));
                leafPredicates.add(new ArrayList<>(ImmutableList.of(leaf.filter().map(FilterNode::getPredicate).orElse(TRUE))));
            }
            mappings.add(mapping);
        }

        private boolean tryAdd(Member member, Context context)
        {
            List<ScanSource> candidateLeaves = new ArrayList<>();
            collectScans(member.source(), candidateLeaves);
            if (candidateLeaves.size() != leaves.size()) {
                return false;
            }

            Alignment alignment = new Alignment(context);
            if (!alignment.align(members.getFirst().source(), member.source())) {
                return false;
            }

            // at most one table scan may have different filters, otherwise the merged scans produce rows no aggregation needs
            int differing = 0;
            for (int leaf = 0; leaf < leaves.size(); leaf++) {
                Set<Expression> predicates = new HashSet<>(leafPredicates.get(leaf));
                predicates.add(alignment.predicates.get(leaf));
                if (predicates.size() > 1) {
                    differing++;
                }
            }
            if (differing > 1) {
                return false;
            }

            // the scans of a table must differ at most in the columns they read, not for example in the snapshot
            for (int leaf = 0; leaf < leaves.size(); leaf++) {
                Map<ColumnHandle, Symbol> columns = new LinkedHashMap<>(leafColumns.get(leaf));
                columns.putAll(alignment.addedColumns.get(leaf));
                List<TableHandle> tables = new ArrayList<>();
                leafScans.get(leaf).forEach(scan -> tables.add(scan.getTable()));
                tables.add(candidateLeaves.get(leaf).scan().getTable());
                if (!readSameTable(tables, columns, context.getSession())) {
                    return false;
                }
            }

            for (int leaf = 0; leaf < leaves.size(); leaf++) {
                leafColumns.get(leaf).putAll(alignment.addedColumns.get(leaf));
                leafScans.get(leaf).add(candidateLeaves.get(leaf).scan());
                leafPredicates.get(leaf).add(alignment.predicates.get(leaf));
            }
            mappings.add(alignment.mapping);
            members.add(member);
            return true;
        }

        private final class Alignment
        {
            private final Context context;
            private final Map<Symbol, Symbol> mapping = new HashMap<>();
            private final List<Map<ColumnHandle, Symbol>> addedColumns = new ArrayList<>();
            private final List<Expression> predicates = new ArrayList<>();
            private int leaf;

            private Alignment(Context context)
            {
                this.context = context;
                for (int i = 0; i < leaves.size(); i++) {
                    addedColumns.add(new LinkedHashMap<>());
                    predicates.add(TRUE);
                }
            }

            private boolean align(Source first, Source other)
            {
                if (first instanceof ScanSource firstScan && other instanceof ScanSource otherScan) {
                    return alignScans(firstScan.scan(), otherScan);
                }
                if (first instanceof JoinSource firstJoin && other instanceof JoinSource otherJoin) {
                    if (!align(firstJoin.left(), otherJoin.left()) || !align(firstJoin.right(), otherJoin.right())) {
                        return false;
                    }
                    SymbolMapper mapper = SymbolMapper.symbolMapper(mapping);
                    Set<EquiJoinClause> criteria = new HashSet<>();
                    for (EquiJoinClause clause : otherJoin.join().getCriteria()) {
                        criteria.add(new EquiJoinClause(mapper.map(clause.getLeft()), mapper.map(clause.getRight())));
                    }
                    return firstJoin.join().getCriteria().size() == otherJoin.join().getCriteria().size() &&
                            criteria.equals(new HashSet<>(firstJoin.join().getCriteria())) &&
                            firstJoin.join().getFilter().equals(otherJoin.join().getFilter().map(mapper::map));
                }
                if (first instanceof FilterSource firstFilter && other instanceof FilterSource otherFilter) {
                    return align(firstFilter.source(), otherFilter.source()) &&
                            firstFilter.filter().getPredicate().equals(SymbolMapper.symbolMapper(mapping).map(otherFilter.filter().getPredicate()));
                }
                return false;
            }

            private boolean alignScans(TableScanNode first, ScanSource other)
            {
                int index = leaf++;
                TableScanNode scan = other.scan();
                if (first.isUpdateTarget() != scan.isUpdateTarget() ||
                        !first.getEnforcedConstraint().equals(scan.getEnforcedConstraint()) ||
                        !first.getUseConnectorNodePartitioning().equals(scan.getUseConnectorNodePartitioning()) ||
                        !metadata.getTableName(context.getSession(), first.getTable()).equals(metadata.getTableName(context.getSession(), scan.getTable()))) {
                    return false;
                }
                Map<ColumnHandle, Symbol> columns = leafColumns.get(index);
                for (Map.Entry<Symbol, ColumnHandle> entry : scan.getAssignments().entrySet()) {
                    Symbol column = columns.get(entry.getValue());
                    if (column == null) {
                        column = addedColumns.get(index).computeIfAbsent(
                                entry.getValue(),
                                _ -> context.getSymbolAllocator().newSymbol(entry.getKey().name(), entry.getKey().type()));
                    }
                    mapping.put(entry.getKey(), column);
                }
                predicates.set(index, other.filter().map(filter -> SymbolMapper.symbolMapper(mapping).map(filter.getPredicate())).orElse(TRUE));
                return true;
            }
        }
    }

    /**
     * Returns whether the handles are the same, or become the same when the connector selects the given columns,
     * as connectors like Iceberg record the columns a scan reads in its table handle.
     */
    private boolean readSameTable(List<TableHandle> tables, Map<ColumnHandle, Symbol> columns, Session session)
    {
        if (tables.stream().distinct().count() == 1) {
            return true;
        }
        return tables.stream()
                .map(table -> withAllColumns(table, columns, session))
                .distinct()
                .count() == 1;
    }

    /**
     * Returns the handle the connector uses to read all the given columns of the table,
     * or the given handle if the connector does more than select the columns.
     */
    private TableHandle withAllColumns(TableHandle table, Map<ColumnHandle, Symbol> columnSymbols, Session session)
    {
        ImmutableList.Builder<ConnectorExpression> projections = ImmutableList.builder();
        ImmutableMap.Builder<String, ColumnHandle> assignments = ImmutableMap.builder();
        int index = 0;
        for (Map.Entry<ColumnHandle, Symbol> column : columnSymbols.entrySet()) {
            String name = "column_" + index++;
            projections.add(new Variable(name, column.getValue().type()));
            assignments.put(name, column.getKey());
        }
        Map<String, ColumnHandle> requested = assignments.buildOrThrow();
        Optional<ProjectionApplicationResult<TableHandle>> result = metadata.applyProjection(session, table, projections.build(), requested);
        if (result.isEmpty()) {
            return table;
        }
        // the connector must only select the columns: every projection is a variable assigned to the requested column
        Map<String, ColumnHandle> resultAssignments = new HashMap<>();
        for (Assignment assignment : result.get().getAssignments()) {
            resultAssignments.put(assignment.getVariable(), assignment.getColumn());
        }
        List<ConnectorExpression> resultProjections = result.get().getProjections();
        if (resultProjections.size() != requested.size()) {
            return table;
        }
        int position = 0;
        for (ColumnHandle column : requested.values()) {
            if (!(resultProjections.get(position++) instanceof Variable variable) || !column.equals(resultAssignments.get(variable.getName()))) {
                return table;
            }
        }
        return result.get().getHandle();
    }

    private PlanNode merge(Group group, Context context)
    {
        List<Member> members = group.members;

        // the table scan with different filters, if any
        int differingLeaf = -1;
        for (int leaf = 0; leaf < group.leaves.size(); leaf++) {
            if (new HashSet<>(group.leafPredicates.get(leaf)).size() > 1) {
                differingLeaf = leaf;
            }
        }

        PlanNode source = mergeSource(group, members.getFirst().source(), new int[] {0}, context);

        // predicate of each member, true if the members have the same sources
        List<Expression> predicates = new ArrayList<>();
        for (int i = 0; i < members.size(); i++) {
            predicates.add(differingLeaf < 0 ? TRUE : group.leafPredicates.get(differingLeaf).get(i));
        }

        // masks are computed first, as projected aggregation inputs are evaluated only for the rows of their mask
        Assignments.Builder masks = Assignments.builder();
        masks.putIdentities(source.getOutputSymbols());
        Map<Symbol, Expression> inputProjections = new LinkedHashMap<>();
        Map<Expression, Symbol> maskSymbols = new HashMap<>();
        ImmutableMap.Builder<Symbol, Aggregation> aggregations = ImmutableMap.builder();
        Assignments.Builder outputs = Assignments.builder();
        for (int i = 0; i < members.size(); i++) {
            Member member = members.get(i);
            Map<Symbol, Symbol> mapping = new HashMap<>(group.mappings.get(i));

            // aggregations with the same filter share one mask
            Expression predicate = predicates.get(i);
            Symbol mask = maskSymbols.get(predicate);
            if (mask == null) {
                mask = context.getSymbolAllocator().newSymbol("mask", BOOLEAN);
                maskSymbols.put(predicate, mask);
                masks.put(mask, predicate.equals(TRUE) ? TRUE : new Coalesce(predicate, FALSE));
            }

            if (member.inputProject().isPresent()) {
                SymbolMapper mapper = SymbolMapper.symbolMapper(mapping);
                for (Map.Entry<Symbol, Expression> entry : member.inputProject().get().getAssignments().assignments().entrySet()) {
                    Expression expression = mapper.map(entry.getValue());
                    if (expression instanceof Reference reference) {
                        mapping.put(entry.getKey(), Symbol.from(reference));
                    }
                    else {
                        // evaluate only for the rows of this aggregation, as other rows may fail the expression
                        inputProjections.put(entry.getKey(), new Case(ImmutableList.of(new WhenClause(mask.toSymbolReference(), expression)), new Constant(entry.getKey().type(), null)));
                    }
                }
            }

            SymbolMapper mapper = SymbolMapper.symbolMapper(mapping);
            for (Map.Entry<Symbol, Aggregation> entry : member.aggregation().getAggregations().entrySet()) {
                Aggregation aggregation = mapper.map(entry.getValue());
                aggregations.put(entry.getKey(), new Aggregation(
                        aggregation.getResolvedFunction(),
                        aggregation.getArguments(),
                        aggregation.isDistinct(),
                        Optional.empty(),
                        aggregation.getOrderingScheme(),
                        Optional.of(mask)));
            }

            if (member.outputProject().isPresent()) {
                outputs.putAll(member.outputProject().get().getAssignments());
            }
            else {
                outputs.putIdentities(member.aggregation().getOutputSymbols());
            }
        }

        source = new ProjectNode(context.getIdAllocator().getNextId(), source, masks.build());
        if (!inputProjections.isEmpty()) {
            source = new ProjectNode(
                    context.getIdAllocator().getNextId(),
                    source,
                    Assignments.builder()
                            .putIdentities(source.getOutputSymbols())
                            .putAll(inputProjections)
                            .build());
        }

        AggregationNode aggregation = AggregationNode.builderFrom(members.getFirst().aggregation())
                .setId(context.getIdAllocator().getNextId())
                .setSource(source)
                .setAggregations(aggregations.buildOrThrow())
                .setGroupingSets(globalAggregation())
                .setPreGroupedSymbols(ImmutableList.of())
                .build();
        return new ProjectNode(context.getIdAllocator().getNextId(), aggregation, outputs.build());
    }

    /**
     * Builds the source of the merged aggregation from the source of the first member. Each table scan reads
     * the columns of all members and is filtered with the filters of all members.
     */
    private PlanNode mergeSource(Group group, Source source, int[] leafIndex, Context context)
    {
        switch (source) {
            case ScanSource scanSource -> {
                int leaf = leafIndex[0]++;
                TableScanNode first = scanSource.scan();
                Map<ColumnHandle, Symbol> columns = group.leafColumns.get(leaf);
                List<TableScanNode> scans = group.leafScans.get(leaf);
                // Scans of the same table may have different handles because the connector recorded
                // the columns they read (column pruning), so ask for a handle that reads all columns
                TableHandle table = scans.stream().map(TableScanNode::getTable).distinct().count() == 1 ? first.getTable() : withAllColumns(first.getTable(), columns, context.getSession());

                ImmutableList.Builder<Symbol> outputs = ImmutableList.builder();
                ImmutableMap.Builder<Symbol, ColumnHandle> assignments = ImmutableMap.builder();
                columns.forEach((handle, symbol) -> {
                    outputs.add(symbol);
                    assignments.put(symbol, handle);
                });
                PlanNode result = new TableScanNode(
                        context.getIdAllocator().getNextId(),
                        table,
                        outputs.build(),
                        assignments.buildOrThrow(),
                        first.getEnforcedConstraint(),
                        Optional.empty(),
                        first.isUpdateTarget(),
                        first.getUseConnectorNodePartitioning());

                List<Expression> predicates = group.leafPredicates.get(leaf);
                if (!predicates.contains(TRUE)) {
                    result = new FilterNode(context.getIdAllocator().getNextId(), result, combineDisjuncts(predicates));
                }
                return result;
            }
            case FilterSource filterSource -> {
                PlanNode result = mergeSource(group, filterSource.source(), leafIndex, context);
                return new FilterNode(context.getIdAllocator().getNextId(), result, filterSource.filter().getPredicate());
            }
            case JoinSource joinSource -> {
                PlanNode left = mergeSource(group, joinSource.left(), leafIndex, context);
                PlanNode right = mergeSource(group, joinSource.right(), leafIndex, context);
                JoinNode join = joinSource.join();
                return new JoinNode(
                        context.getIdAllocator().getNextId(),
                        INNER,
                        left,
                        right,
                        join.getCriteria(),
                        left.getOutputSymbols(),
                        right.getOutputSymbols(),
                        false,
                        join.getFilter(),
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableMap.of(),
                        Optional.empty());
            }
        }
    }
}
