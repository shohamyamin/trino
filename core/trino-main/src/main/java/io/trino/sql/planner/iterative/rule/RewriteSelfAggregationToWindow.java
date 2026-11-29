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
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.isRewriteSelfAggregationToWindow;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.sql.ir.IrUtils.combineDisjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.Patterns.aggregation;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;
import static java.util.Objects.requireNonNull;

/**
 * Computes an aggregate of a table that is compared with the rows of the same table,
 * as in {@code WHERE x < (SELECT avg(x) FROM t WHERE t.k = outer.k)}, with a window function
 * over the rows of the outer block instead of a second scan, aggregation and join.
 * <p>
 * Subquery decorrelation produces
 * <pre>
 *   - Aggregation (group by all outputs of L, unique): f(x')
 *     - LeftJoin (k = k')
 *       - AssignUniqueId (unique)
 *         - L = T-copy join E (T-copy.k = E.k)
 *       - T
 * </pre>
 * where T is a join tree of table scans and L contains the same tables with the same predicates and
 * the same joins among them, plus the tables E that are joined to T only through the correlation key.
 * Every row of the key partition of T then occurs in L the same number of times (the number of
 * matching rows of E, which depends on the key only), so for functions that do not change when every
 * row is repeated a constant number of times (min, max, avg) the aggregate of the rows of T with the
 * key of a row of L equals the window aggregate over L partitioned by the key. The rule produces
 * <pre>
 *   - Window (partition by k): f(x)
 *     - AssignUniqueId (unique)
 *       - L
 * </pre>
 * Keys of L that are not equated with another table by an inner join of L may be null, such rows get the aggregate of no rows.
 */
public class RewriteSelfAggregationToWindow
        implements Rule<AggregationNode>
{
    private static final Pattern<AggregationNode> PATTERN = aggregation()
            .matching(aggregation -> aggregation.getStep() == SINGLE &&
                    !aggregation.hasEmptyGroupingSet() &&
                    aggregation.getGroupingSetCount() == 1 &&
                    aggregation.getGroupIdSymbol().isEmpty() &&
                    !aggregation.getAggregations().isEmpty());

    private static final Set<CatalogSchemaFunctionName> REPETITION_INVARIANT_FUNCTIONS = ImmutableSet.of(
            builtinFunctionName("min"),
            builtinFunctionName("max"),
            builtinFunctionName("avg"));

    private static final int MAX_MATCHING_ATTEMPTS = 100;

    private final Metadata metadata;

    public RewriteSelfAggregationToWindow(Metadata metadata)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
    }

    @Override
    public Pattern<AggregationNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public boolean isEnabled(Session session)
    {
        return isRewriteSelfAggregationToWindow(session);
    }

    @Override
    public Result apply(AggregationNode aggregation, Captures captures, Context context)
    {
        Lookup lookup = context.getLookup();

        for (Aggregation function : aggregation.getAggregations().values()) {
            if (function.isDistinct() ||
                    function.getFilter().isPresent() ||
                    function.getMask().isPresent() ||
                    function.getOrderingScheme().isPresent() ||
                    !REPETITION_INVARIANT_FUNCTIONS.contains(function.getResolvedFunction().signature().getName()) ||
                    !function.getArguments().stream().allMatch(Reference.class::isInstance)) {
                return Result.empty();
            }
        }

        // [Project] - LeftJoin
        PlanNode node = lookup.resolve(aggregation.getSource());
        Optional<ProjectNode> project = Optional.empty();
        if (node instanceof ProjectNode projectNode) {
            if (!projectNode.getAssignments().expressions().stream().allMatch(expression -> isDeterministic(expression))) {
                return Result.empty();
            }
            project = Optional.of(projectNode);
            node = lookup.resolve(projectNode.getSource());
        }
        if (!(node instanceof JoinNode join) ||
                join.getType() != LEFT ||
                join.getFilter().isPresent() ||
                join.getCriteria().isEmpty() ||
                join.getDistributionType().isPresent() ||
                !join.getDynamicFilters().isEmpty()) {
            return Result.empty();
        }

        // left side: [Project of references] - AssignUniqueId - L
        Map<Symbol, Symbol> leftAliases = new HashMap<>();
        PlanNode left = lookup.resolve(join.getLeft());
        while (left instanceof ProjectNode projectNode) {
            if (!collectAliases(projectNode, leftAliases)) {
                return Result.empty();
            }
            left = lookup.resolve(projectNode.getSource());
        }
        if (!(left instanceof AssignUniqueId assignUniqueId) || !aggregation.getGroupingKeys().contains(assignUniqueId.getIdColumn())) {
            return Result.empty();
        }
        Set<Symbol> leftOutputs = ImmutableSet.copyOf(join.getLeft().getOutputSymbols());
        if (!leftOutputs.containsAll(aggregation.getGroupingKeys())) {
            return Result.empty();
        }

        JoinGraph outer = JoinGraph.of(assignUniqueId.getSource(), lookup);
        if (outer == null) {
            return Result.empty();
        }

        // right side: T
        Map<Symbol, Symbol> rightAliases = new HashMap<>();
        PlanNode right = lookup.resolve(join.getRight());
        while (right instanceof ProjectNode projectNode) {
            if (!collectAliases(projectNode, rightAliases)) {
                return Result.empty();
            }
            right = lookup.resolve(projectNode.getSource());
        }
        JoinGraph inner = JoinGraph.of(right, lookup);
        if (inner == null || inner.leaves().stream().anyMatch(leaf -> leaf.scan().isEmpty())) {
            return Result.empty();
        }

        Optional<Match> match = match(inner, outer, join, leftAliases, rightAliases, context.getSession());
        if (match.isEmpty()) {
            return Result.empty();
        }
        Map<Symbol, Symbol> toOuter = match.get().toOuter();

        // Without a restriction of L by tables that are not part of T, the window buffers as many rows as T has
        // and the rewrite does not pay off. Unknown estimates do not allow to tell.
        double outerRows = context.getStatsProvider().getStats(assignUniqueId.getSource()).getOutputRowCount();
        double innerRows = context.getStatsProvider().getStats(join.getRight()).getOutputRowCount();
        if (Double.isNaN(outerRows) || Double.isNaN(innerRows) || outerRows >= innerRows) {
            return Result.empty();
        }

        // symbols of T used above the join, in terms of L
        Map<Symbol, Symbol> rightToLeft = new HashMap<>();
        Assignments.Builder computed = Assignments.builder();
        boolean hasComputed = false;
        SymbolMapper mapper = new SymbolMapper(symbol -> {
            Symbol mapped = toOuter.get(inner.resolve(normalize(symbol, rightAliases)));
            return mapped == null ? symbol : mapped;
        });
        if (project.isPresent()) {
            for (Map.Entry<Symbol, Expression> entry : project.get().getAssignments().assignments().entrySet()) {
                Symbol output = entry.getKey();
                Expression expression = entry.getValue();
                if (expression instanceof Reference reference && leftOutputs.contains(Symbol.from(reference))) {
                    continue;
                }
                if (expression instanceof Reference reference) {
                    Symbol mapped = toOuter.get(inner.resolve(normalize(Symbol.from(reference), rightAliases)));
                    if (mapped == null) {
                        return Result.empty();
                    }
                    rightToLeft.put(output, mapped);
                }
                else {
                    if (!outerCanCompute(expression, toOuter, inner, rightAliases, leftOutputs)) {
                        return Result.empty();
                    }
                    computed.put(output, mapper.map(expression));
                    hasComputed = true;
                }
            }
        }
        else {
            for (Symbol symbol : join.getRight().getOutputSymbols()) {
                Symbol mapped = toOuter.get(inner.resolve(normalize(symbol, rightAliases)));
                if (mapped == null) {
                    return Result.empty();
                }
                rightToLeft.put(symbol, mapped);
            }
        }

        // the grouping keys must not refer to T
        for (Symbol key : aggregation.getGroupingKeys()) {
            if (!leftOutputs.contains(key)) {
                return Result.empty();
            }
        }

        PlanNode source = join.getLeft();
        if (hasComputed) {
            source = new ProjectNode(
                    context.getIdAllocator().getNextId(),
                    source,
                    Assignments.builder().putIdentities(source.getOutputSymbols()).putAll(computed.build()).build());
        }
        Set<Symbol> sourceOutputs = ImmutableSet.copyOf(source.getOutputSymbols());

        // partition by the keys of the left side, which equal the keys of T (or are null) for every row of L
        List<Symbol> partitionBy = new ArrayList<>();
        for (JoinNode.EquiJoinClause clause : join.getCriteria()) {
            Symbol key = clause.getLeft();
            if (!partitionBy.contains(key)) {
                partitionBy.add(key);
            }
        }

        List<Integer> nullableKeys = match.get().nullableKeys();
        ImmutableMap.Builder<Symbol, WindowNode.Function> functions = ImmutableMap.builder();
        Assignments.Builder outputs = Assignments.builder();
        outputs.putIdentities(aggregation.getGroupingKeys());
        Expression hasNullKey = null;
        if (!nullableKeys.isEmpty()) {
            hasNullKey = combineDisjuncts(nullableKeys.stream().<Expression>map(index -> new IsNull(join.getCriteria().get(index).getLeft().toSymbolReference())).collect(toImmutableList()));
        }
        for (Map.Entry<Symbol, Aggregation> entry : aggregation.getAggregations().entrySet()) {
            Aggregation function = entry.getValue();
            ImmutableList.Builder<Expression> arguments = ImmutableList.builder();
            for (Expression argument : function.getArguments()) {
                Symbol symbol = Symbol.from(argument);
                Symbol mapped = leftOutputs.contains(symbol) || sourceOutputs.contains(symbol) ? symbol : rightToLeft.get(symbol);
                if (mapped == null || !sourceOutputs.contains(mapped)) {
                    return Result.empty();
                }
                arguments.add(mapped.toSymbolReference());
            }
            Symbol output = entry.getKey();
            if (hasNullKey != null) {
                output = context.getSymbolAllocator().newSymbol(entry.getKey());
                outputs.put(entry.getKey(), new Case(ImmutableList.of(new WhenClause(hasNullKey, new Constant(entry.getKey().type(), null))), output.toSymbolReference()));
            }
            else {
                outputs.putIdentity(entry.getKey());
            }
            functions.put(output, new WindowNode.Function(
                    function.getResolvedFunction(),
                    arguments.build(),
                    Optional.empty(),
                    DEFAULT_FRAME,
                    false,
                    false));
        }

        PlanNode window = new WindowNode(
                context.getIdAllocator().getNextId(),
                source,
                new DataOrganizationSpecification(partitionBy, Optional.empty()),
                functions.buildOrThrow(),
                ImmutableSet.of(),
                0);
        return Result.ofPlanNode(new ProjectNode(
                context.getIdAllocator().getNextId(),
                window,
                outputs.build()));
    }

    private static boolean outerCanCompute(Expression expression, Map<Symbol, Symbol> toOuter, JoinGraph inner, Map<Symbol, Symbol> rightAliases, Set<Symbol> leftOutputs)
    {
        for (Symbol symbol : io.trino.sql.planner.SymbolsExtractor.extractUnique(expression)) {
            if (!leftOutputs.contains(symbol) && !toOuter.containsKey(inner.resolve(normalize(symbol, rightAliases)))) {
                return false;
            }
        }
        return isDeterministic(expression);
    }

    private static boolean collectAliases(ProjectNode project, Map<Symbol, Symbol> aliases)
    {
        for (Map.Entry<Symbol, Expression> entry : project.getAssignments().assignments().entrySet()) {
            if (!(entry.getValue() instanceof Reference reference)) {
                return false;
            }
            Symbol source = Symbol.from(reference);
            if (!source.equals(entry.getKey())) {
                aliases.put(entry.getKey(), source);
            }
        }
        return true;
    }

    private static Symbol normalize(Symbol symbol, Map<Symbol, Symbol> aliases)
    {
        Symbol result = symbol;
        for (int i = 0; i < 100; i++) {
            Symbol next = aliases.get(result);
            if (next == null) {
                return result;
            }
            result = next;
        }
        return result;
    }

    /**
     * Finds an assignment of the table scans of T to table scans of L with the same predicates and the same
     * joins, such that all other tables of L are joined to the key only. Returns T symbols (as of the leaf)
     * mapped to L symbols (as of the leaf).
     */
    private Optional<Match> match(
            JoinGraph inner,
            JoinGraph outer,
            JoinNode join,
            Map<Symbol, Symbol> leftAliases,
            Map<Symbol, Symbol> rightAliases,
            Session session)
    {
        // candidates of every leaf of T
        List<List<Integer>> candidates = new ArrayList<>();
        for (Leaf leaf : inner.leaves()) {
            List<Integer> compatible = new ArrayList<>();
            for (int i = 0; i < outer.leaves().size(); i++) {
                if (compatible(leaf, outer.leaves().get(i), session)) {
                    compatible.add(i);
                }
            }
            if (compatible.isEmpty()) {
                return Optional.empty();
            }
            candidates.add(compatible);
        }

        int[] chosen = new int[inner.leaves().size()];
        int[] attempts = new int[1];
        return search(0, chosen, new HashSet<>(), candidates, inner, outer, join, leftAliases, rightAliases, attempts);
    }

    private Optional<Match> search(
            int index,
            int[] chosen,
            Set<Integer> used,
            List<List<Integer>> candidates,
            JoinGraph inner,
            JoinGraph outer,
            JoinNode join,
            Map<Symbol, Symbol> leftAliases,
            Map<Symbol, Symbol> rightAliases,
            int[] attempts)
    {
        if (index == chosen.length) {
            if (++attempts[0] > MAX_MATCHING_ATTEMPTS) {
                return Optional.empty();
            }
            return verify(chosen, inner, outer, join, leftAliases, rightAliases);
        }
        for (int candidate : candidates.get(index)) {
            if (used.contains(candidate)) {
                continue;
            }
            chosen[index] = candidate;
            used.add(candidate);
            Optional<Match> result = search(index + 1, chosen, used, candidates, inner, outer, join, leftAliases, rightAliases, attempts);
            used.remove(candidate);
            if (result.isPresent() || attempts[0] > MAX_MATCHING_ATTEMPTS) {
                return result;
            }
        }
        return Optional.empty();
    }

    private boolean compatible(Leaf inner, Leaf outer, Session session)
    {
        if (outer.scan().isEmpty()) {
            return false;
        }
        TableScanNode innerScan = inner.scan().orElseThrow();
        TableScanNode outerScan = outer.scan().get();
        if (innerScan.isUpdateTarget() != outerScan.isUpdateTarget() ||
                !innerScan.getEnforcedConstraint().equals(outerScan.getEnforcedConstraint())) {
            return false;
        }
        CatalogSchemaTableName innerName = metadata.getTableName(session, innerScan.getTable());
        CatalogSchemaTableName outerName = metadata.getTableName(session, outerScan.getTable());
        if (!innerName.equals(outerName)) {
            return false;
        }
        if (!innerScan.getTable().equals(outerScan.getTable()) &&
                !withAllColumns(innerScan.getTable(), innerScan, outerScan, session).equals(withAllColumns(outerScan.getTable(), innerScan, outerScan, session))) {
            return false;
        }

        // every column read by T must be output by the leaf of L, and the predicates must be equal
        Map<Symbol, Symbol> columns = columnMapping(inner, outer);
        if (columns == null) {
            return false;
        }
        Map<Symbol, Symbol> scanColumns = scanColumnMapping(innerScan, outerScan);
        if (scanColumns == null) {
            return false;
        }
        SymbolMapper mapper = SymbolMapper.symbolMapper(scanColumns);
        Set<Expression> innerPredicate = new HashSet<>();
        inner.predicate().ifPresent(predicate -> extractConjuncts(mapper.map(predicate)).forEach(innerPredicate::add));
        Set<Expression> outerPredicate = new HashSet<>();
        outer.predicate().ifPresent(predicate -> outerPredicate.addAll(extractConjuncts(predicate)));
        return innerPredicate.equals(outerPredicate);
    }

    /**
     * Returns the handle the connector uses to read all columns of both scans, or the given handle if
     * the connector does more than select the columns. Handles of the same table version are equal then.
     */
    private TableHandle withAllColumns(TableHandle table, TableScanNode first, TableScanNode second, Session session)
    {
        Map<ColumnHandle, Type> columns = new LinkedHashMap<>();
        for (TableScanNode scan : ImmutableList.of(first, second)) {
            scan.getAssignments().forEach((symbol, column) -> columns.putIfAbsent(column, symbol.type()));
        }
        ImmutableList.Builder<ConnectorExpression> projections = ImmutableList.builder();
        ImmutableMap.Builder<String, ColumnHandle> assignments = ImmutableMap.builder();
        int index = 0;
        for (Map.Entry<ColumnHandle, Type> column : columns.entrySet()) {
            String name = "column_" + index++;
            projections.add(new Variable(name, column.getValue()));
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

    /**
     * Maps symbols output by the leaf of T to symbols output by the leaf of L reading the same column.
     */
    private static Map<Symbol, Symbol> columnMapping(Leaf inner, Leaf outer)
    {
        Map<ColumnHandle, Symbol> outerColumns = new HashMap<>();
        for (Symbol symbol : outer.outputs()) {
            outerColumns.put(outer.columns().get(symbol), symbol);
        }
        Map<Symbol, Symbol> result = new HashMap<>();
        for (Symbol symbol : inner.outputs()) {
            Symbol mapped = outerColumns.get(inner.columns().get(symbol));
            if (mapped == null) {
                return null;
            }
            result.put(symbol, mapped);
        }
        return result;
    }

    /**
     * Maps scan symbols of T to scan symbols of L reading the same column.
     */
    private static Map<Symbol, Symbol> scanColumnMapping(TableScanNode inner, TableScanNode outer)
    {
        Map<ColumnHandle, Symbol> outerColumns = new HashMap<>();
        outer.getAssignments().forEach((symbol, column) -> outerColumns.put(column, symbol));
        Map<Symbol, Symbol> result = new HashMap<>();
        for (Map.Entry<Symbol, ColumnHandle> entry : inner.getAssignments().entrySet()) {
            Symbol mapped = outerColumns.get(entry.getValue());
            if (mapped != null) {
                result.put(entry.getKey(), mapped);
            }
        }
        return result;
    }

    private Optional<Match> verify(
            int[] chosen,
            JoinGraph inner,
            JoinGraph outer,
            JoinNode join,
            Map<Symbol, Symbol> leftAliases,
            Map<Symbol, Symbol> rightAliases)
    {
        // symbols of T leaves to symbols of L leaves
        Map<Symbol, Symbol> toOuter = new HashMap<>();
        Set<Symbol> matched = new HashSet<>();
        Set<Integer> matchedLeaves = new HashSet<>();
        for (int i = 0; i < chosen.length; i++) {
            Leaf innerLeaf = inner.leaves().get(i);
            Leaf outerLeaf = outer.leaves().get(chosen[i]);
            toOuter.putAll(columnMapping(innerLeaf, outerLeaf));
            matchedLeaves.add(chosen[i]);
            matched.addAll(outerLeaf.outputs());
        }

        // the joins among the matched tables of L are those of T
        UnionFind innerClasses = new UnionFind();
        Set<Symbol> innerSymbols = new HashSet<>();
        for (Symbol[] edge : inner.edges()) {
            Symbol a = toOuter.get(edge[0]);
            Symbol b = toOuter.get(edge[1]);
            if (a == null || b == null) {
                return Optional.empty();
            }
            innerClasses.union(a, b);
            innerSymbols.add(a);
            innerSymbols.add(b);
        }
        UnionFind matchedClasses = new UnionFind();
        Set<Symbol> matchedSymbols = new HashSet<>();
        UnionFind allClasses = new UnionFind();
        for (Symbol[] edge : outer.edges()) {
            allClasses.union(edge[0], edge[1]);
            boolean firstMatched = matched.contains(edge[0]);
            boolean secondMatched = matched.contains(edge[1]);
            if (firstMatched && secondMatched) {
                matchedClasses.union(edge[0], edge[1]);
                matchedSymbols.add(edge[0]);
                matchedSymbols.add(edge[1]);
            }
        }
        if (!innerSymbols.equals(matchedSymbols) || !innerClasses.partition(innerSymbols).equals(matchedClasses.partition(matchedSymbols))) {
            return Optional.empty();
        }

        // the correlation keys, in terms of the matched leaves of L
        Set<Symbol> keys = new HashSet<>();
        List<Symbol> keyImages = new ArrayList<>();
        for (JoinNode.EquiJoinClause clause : join.getCriteria()) {
            Symbol image = toOuter.get(inner.resolve(normalize(clause.getRight(), rightAliases)));
            if (image == null) {
                return Optional.empty();
            }
            keyImages.add(image);
            keys.add(image);
        }
        Set<Symbol> keyClass = new HashSet<>();
        for (Symbol key : keys) {
            keyClass.addAll(matchedClasses.classOf(key, matchedSymbols));
        }

        // tables that are not matched are joined to the key only
        for (Symbol[] edge : outer.edges()) {
            boolean firstMatched = matched.contains(edge[0]);
            boolean secondMatched = matched.contains(edge[1]);
            if (firstMatched != secondMatched) {
                Symbol matchedSide = firstMatched ? edge[0] : edge[1];
                if (!keyClass.contains(matchedSide)) {
                    return Optional.empty();
                }
            }
        }

        // every row of L has a key equal to the key of T
        // (keys that are not equated to another table may be null: such rows have no match in the join)
        List<Integer> nullableKeys = new ArrayList<>();
        List<JoinNode.EquiJoinClause> criteria = join.getCriteria();
        for (int i = 0; i < criteria.size(); i++) {
            Symbol leftKey = outer.resolve(normalize(criteria.get(i).getLeft(), leftAliases));
            Symbol image = keyImages.get(i);
            if (leftKey.equals(image)) {
                if (!allClasses.contains(image)) {
                    nullableKeys.add(i);
                }
            }
            else if (!allClasses.sameClass(leftKey, image)) {
                return Optional.empty();
            }
        }
        return Optional.of(new Match(toOuter, nullableKeys));
    }

    private record Match(Map<Symbol, Symbol> toOuter, List<Integer> nullableKeys) {}

    /**
     * A table scan with the projections of references and the filter on top of it.
     */
    private record Leaf(PlanNode node, Optional<TableScanNode> scan, Optional<Expression> predicate, List<Symbol> outputs, Map<Symbol, ColumnHandle> columns) {}

    /**
     * Leaves and equality criteria of a tree of inner joins. The edges and leaf outputs are in terms of leaf symbols.
     */
    private record JoinGraph(List<Leaf> leaves, List<Symbol[]> edges, Map<Symbol, Symbol> aliases)
    {
        Symbol resolve(Symbol symbol)
        {
            return normalize(symbol, aliases);
        }

        static JoinGraph of(PlanNode root, Lookup lookup)
        {
            List<Leaf> leaves = new ArrayList<>();
            List<Symbol[]> edges = new ArrayList<>();
            Map<Symbol, Symbol> aliases = new HashMap<>();
            if (!collect(root, lookup, leaves, edges, aliases)) {
                return null;
            }
            List<Symbol[]> normalized = new ArrayList<>();
            for (Symbol[] edge : edges) {
                normalized.add(new Symbol[] {normalize(edge[0], aliases), normalize(edge[1], aliases)});
            }
            return new JoinGraph(leaves, normalized, aliases);
        }

        private static boolean collect(PlanNode root, Lookup lookup, List<Leaf> leaves, List<Symbol[]> edges, Map<Symbol, Symbol> aliases)
        {
            PlanNode node = lookup.resolve(root);
            Map<Symbol, Symbol> projected = new HashMap<>();
            PlanNode current = node;
            boolean onlyReferences = true;
            while (current instanceof ProjectNode project) {
                if (!collectAliases(project, projected)) {
                    onlyReferences = false;
                    break;
                }
                current = lookup.resolve(project.getSource());
            }
            if (onlyReferences && current instanceof JoinNode join &&
                    join.getType() == INNER &&
                    join.getFilter().isEmpty() &&
                    join.getDynamicFilters().isEmpty()) {
                aliases.putAll(projected);
                for (JoinNode.EquiJoinClause clause : join.getCriteria()) {
                    edges.add(new Symbol[] {clause.getLeft(), clause.getRight()});
                }
                return collect(join.getLeft(), lookup, leaves, edges, aliases) && collect(join.getRight(), lookup, leaves, edges, aliases);
            }
            leaves.add(leafOf(node, lookup));
            return true;
        }

        private static Leaf leafOf(PlanNode root, Lookup lookup)
        {
            Map<Symbol, Symbol> aliases = new HashMap<>();
            PlanNode node = root;
            while (node instanceof ProjectNode project) {
                if (!collectAliases(project, aliases)) {
                    return opaque(root);
                }
                node = lookup.resolve(project.getSource());
            }
            Optional<Expression> predicate = Optional.empty();
            if (node instanceof FilterNode filter) {
                if (!isDeterministic(filter.getPredicate())) {
                    return opaque(root);
                }
                predicate = Optional.of(filter.getPredicate());
                node = lookup.resolve(filter.getSource());
            }
            if (!(node instanceof TableScanNode scan)) {
                return opaque(root);
            }
            Map<Symbol, ColumnHandle> columns = new LinkedHashMap<>();
            for (Symbol output : root.getOutputSymbols()) {
                Symbol scanSymbol = normalize(output, aliases);
                ColumnHandle column = scan.getAssignments().get(scanSymbol);
                if (column == null) {
                    return opaque(root);
                }
                columns.put(output, column);
            }
            return new Leaf(root, Optional.of(scan), predicate, ImmutableList.copyOf(root.getOutputSymbols()), columns);
        }

        private static Leaf opaque(PlanNode root)
        {
            return new Leaf(root, Optional.empty(), Optional.empty(), ImmutableList.copyOf(root.getOutputSymbols()), ImmutableMap.of());
        }
    }

    private static class UnionFind
    {
        private final Map<Symbol, Symbol> parent = new HashMap<>();

        Symbol find(Symbol symbol)
        {
            Symbol root = symbol;
            while (parent.containsKey(root) && !parent.get(root).equals(root)) {
                root = parent.get(root);
            }
            parent.putIfAbsent(symbol, root);
            return root;
        }

        void union(Symbol a, Symbol b)
        {
            parent.putIfAbsent(a, a);
            parent.putIfAbsent(b, b);
            Symbol rootA = find(a);
            Symbol rootB = find(b);
            if (!rootA.equals(rootB)) {
                parent.put(rootA, rootB);
            }
        }

        boolean contains(Symbol symbol)
        {
            return parent.containsKey(symbol);
        }

        boolean sameClass(Symbol a, Symbol b)
        {
            return parent.containsKey(a) && parent.containsKey(b) && find(a).equals(find(b));
        }

        Set<Symbol> classOf(Symbol symbol, Set<Symbol> universe)
        {
            Set<Symbol> result = new LinkedHashSet<>();
            result.add(symbol);
            if (parent.containsKey(symbol)) {
                Symbol root = find(symbol);
                for (Symbol other : universe) {
                    if (parent.containsKey(other) && find(other).equals(root)) {
                        result.add(other);
                    }
                }
            }
            return result;
        }

        Set<Set<Symbol>> partition(Set<Symbol> universe)
        {
            Map<Symbol, Set<Symbol>> classes = new HashMap<>();
            for (Symbol symbol : universe) {
                classes.computeIfAbsent(find(symbol), _ -> new HashSet<>()).add(symbol);
            }
            return new HashSet<>(classes.values());
        }
    }
}
