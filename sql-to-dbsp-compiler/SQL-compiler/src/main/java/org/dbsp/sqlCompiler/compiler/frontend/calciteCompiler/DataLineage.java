package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler;

import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.AsofJoin;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.SetOp;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableFunctionScan;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexCorrelVariable;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexOver;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.rex.RexWindow;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlOrderBy;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlWith;
import org.apache.calcite.util.ImmutableBitSet;
import org.dbsp.sqlCompiler.compiler.errors.SourcePositionRange;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlCreateTable;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlCreateView;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlExtendedColumnDeclaration;
import org.dbsp.sqlCompiler.compiler.frontend.statements.CreateRelationStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.CreateTableStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.CreateViewStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.DeclareViewStatement;
import org.dbsp.util.IIndentStream;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Computes table- and column-level data lineage from the Calcite plans of the views.
 *
 * <p>Lineage is one hop: a reference to another table or view in a plan is a {@link TableScan},
 * and the analysis stops there. For each view column the analysis gives the upstream columns
 * that flow into its value ("direct" kinds). For each view it gives the upstream columns that
 * decide which rows the view has ("indirect" kinds), once per view.
 *
 * <p>The analysis over-approximates: a plan node that it does not know makes each output
 * column depend on all input columns. */
public class DataLineage {
    /** How an upstream column contributes. The codes follow the OpenLineage transformation subtypes. */
    public enum Kind {
        // Order of the direct kinds and CONDITIONAL is the merge order: a later kind is stronger.
        /** Decides a column value only through a condition, as in a CASE condition. */
        CONDITIONAL("I:C"),
        /** The value is copied without change. */
        IDENTITY("D:I"),
        /** The value is computed from the upstream value. */
        TRANSFORMATION("D:T"),
        /** The value is an aggregate over upstream values. */
        AGGREGATION("D:A"),
        // Indirect kinds that decide the rows of a relation.
        FILTER("I:F"),
        JOIN("I:J"),
        GROUP_BY("I:G"),
        SORT("I:S"),
        WINDOW("I:W");

        final String code;

        Kind(String code) {
            this.code = code;
        }

        /** The kind of an upstream column of an input column, seen through an expression of kind {@code this}. */
        Kind compose(Kind inner) {
            if (this == CONDITIONAL || inner == CONDITIONAL)
                return CONDITIONAL;
            return this.ordinal() >= inner.ordinal() ? this : inner;
        }
    }

    /** The upstream columns of one column: maps an encoded upstream column to the strongest kind. */
    static final class Sources {
        final Map<Long, Kind> byColumn = new HashMap<>();

        void add(long column, Kind kind) {
            this.byColumn.merge(column, kind, (a, b) -> a.ordinal() >= b.ordinal() ? a : b);
        }

        /** Add all sources of {@code other}, seen through an expression of kind {@code outer}. */
        void addComposed(Sources other, Kind outer) {
            for (Map.Entry<Long, Kind> e: other.byColumn.entrySet())
                this.add(e.getKey(), outer.compose(e.getValue()));
        }
    }

    /** The upstream columns that decide the rows of one view; one entry per kind. */
    static final class RowSources {
        final Map<Long, EnumSet<Kind>> byColumn = new HashMap<>();

        void add(Sources sources, Kind kind) {
            for (long column: sources.byColumn.keySet())
                this.byColumn.computeIfAbsent(column, k -> EnumSet.noneOf(Kind.class)).add(kind);
        }
    }

    /** A table or view of the program, with its position in the output.
     * @param span        Source range of the name in the CREATE statement, or null if unknown.
     * @param columnSpans Parallel to {@code columns}; null items are columns with no known source range.
     *                    Empty if {@code span} is null. */
    record Relation(int index, String name, String kind, List<String> columns,
                    @Nullable CreateViewStatement view,
                    @Nullable SourcePositionRange span,
                    List<SourcePositionRange> columnSpans) {}

    final List<Relation> relations = new ArrayList<>();
    final Map<String, Relation> byName = new HashMap<>();

    /** @param declared All tables and views of the program, in declaration order. */
    public DataLineage(List<CreateRelationStatement> declared) {
        for (CreateRelationStatement statement: declared) {
            String kind;
            CreateViewStatement view = null;
            if (statement.is(CreateTableStatement.class)) {
                kind = "table";
            } else {
                view = statement.to(CreateViewStatement.class);
                kind = view.getViewKind() == SqlCreateView.ViewKind.LOCAL ? "local_view" : "view";
            }
            List<String> columns = Linq.map(statement.getColumns(), c -> c.getName().name());
            SourcePositionRange span = nameSpan(statement);
            List<SourcePositionRange> columnSpans = span == null
                    ? List.of() : columnSpans(statement, columns.size());
            Relation relation = new Relation(
                    this.relations.size(), statement.getName().name(), kind, columns, view, span, columnSpans);
            this.relations.add(relation);
            this.byName.put(relation.name, relation);
        }
    }

    /** The range, or null if it is not a valid source range. */
    @Nullable
    static SourcePositionRange validRange(@Nullable SqlNode node) {
        if (node == null)
            return null;
        SourcePositionRange range = new SourcePositionRange(node.getParserPosition());
        return range.isValid() ? range : null;
    }

    /** The range of the relation name in its CREATE statement. */
    @Nullable
    static SourcePositionRange nameSpan(CreateRelationStatement statement) {
        SqlNode sql = statement.parsedStatement.statement();
        if (sql instanceof SqlCreateTable table)
            return validRange(table.name);
        if (sql instanceof SqlCreateView view)
            return validRange(view.name);
        return null;
    }

    /** One range per column, null where the column has no known source range. */
    static List<SourcePositionRange> columnSpans(CreateRelationStatement statement, int columnCount) {
        List<SourcePositionRange> result = new ArrayList<>();
        SqlNode sql = statement.parsedStatement.statement();
        if (sql instanceof SqlCreateTable table) {
            // Same order as the column metadata: constraints are skipped.
            for (SqlNode item: table.columnsOrForeignKeys) {
                if (item instanceof SqlExtendedColumnDeclaration column)
                    result.add(validRange(column.name));
            }
        } else if (sql instanceof SqlCreateView view) {
            result.addAll(viewColumnSpans(view));
        }
        // Defensive: keep the list parallel to the columns.
        if (result.size() != columnCount) {
            result.clear();
            for (int i = 0; i < columnCount; i++)
                result.add(null);
        }
        return result;
    }

    /** Ranges of the columns of a view: the explicit column list, else the select list of the query. */
    static List<SourcePositionRange> viewColumnSpans(SqlCreateView view) {
        SqlNodeList items = view.columnList;
        if (items == null) {
            SqlNode query = view.query;
            // Look through the wrappers that do not change the select list.
            while (true) {
                if (query instanceof SqlOrderBy orderBy)
                    query = orderBy.query;
                else if (query instanceof SqlWith with)
                    query = with.body;
                else if (query != null && (query.getKind() == SqlKind.UNION
                        || query.getKind() == SqlKind.INTERSECT || query.getKind() == SqlKind.EXCEPT))
                    query = ((SqlCall) query).operand(0);
                else
                    break;
            }
            if (!(query instanceof SqlSelect select))
                return List.of();
            items = select.getSelectList();
            for (SqlNode item: items) {
                if (item instanceof SqlIdentifier id && id.isStar())
                    return List.of();
            }
        }
        List<SourcePositionRange> result = new ArrayList<>();
        for (SqlNode item: items)
            result.add(validRange(item));
        // The validator expands a star in place, and all expanded items get the position of the star.
        // Such items do not point to a column, so drop them.
        List<SourcePositionRange> ranges = new ArrayList<>(result);
        result.replaceAll(range -> Collections.frequency(ranges, range) > 1 ? null : range);
        return result;
    }

    static long encode(int relation, int column) {
        return ((long) relation << 32) | column;
    }

    /** Write the lineage of all relations as a JSON object. */
    public void writeJson(IIndentStream stream) {
        List<List<Sources>> columns = new ArrayList<>();
        List<RowSources> rows = new ArrayList<>();
        for (Relation relation: this.relations) {
            RowSources rowSources = new RowSources();
            List<Sources> columnSources;
            if (relation.view == null) {
                columnSources = Linq.map(relation.columns, c -> new Sources());
            } else {
                columnSources = new ViewAnalysis(rowSources).analyzeView(relation.view);
            }
            columns.add(columnSources);
            rows.add(rowSources);
        }

        stream.append("{").increase();
        stream.appendJsonLabelAndColon("relations").append("[").increase();
        for (Relation relation: this.relations) {
            if (relation.index > 0)
                stream.append(",").newline();
            stream.append("{\"name\": ").append(Utilities.doubleQuote(relation.name, false))
                    .append(", \"kind\": ").append(Utilities.doubleQuote(relation.kind, false))
                    .append(", \"columns\": [")
                    .append(String.join(", ", Linq.map(relation.columns, c -> Utilities.doubleQuote(c, false))))
                    .append("]");
            if (relation.span != null) {
                stream.append(", \"span\": ");
                writeSpan(stream, relation.span);
                stream.append(", \"column_spans\": [");
                for (int c = 0; c < relation.columnSpans.size(); c++) {
                    if (c > 0)
                        stream.append(", ");
                    SourcePositionRange columnSpan = relation.columnSpans.get(c);
                    if (columnSpan == null)
                        stream.append("null");
                    else
                        writeSpan(stream, columnSpan);
                }
                stream.append("]");
            }
            stream.append("}");
        }
        stream.newline().decrease().append("],").newline();

        stream.appendJsonLabelAndColon("columns").append("[").increase();
        for (int r = 0; r < columns.size(); r++) {
            if (r > 0)
                stream.append(",").newline();
            stream.append("[");
            List<Sources> relationColumns = columns.get(r);
            for (int c = 0; c < relationColumns.size(); c++) {
                if (c > 0)
                    stream.append(", ");
                TreeMap<Long, EnumSet<Kind>> sorted = new TreeMap<>();
                relationColumns.get(c).byColumn.forEach((column, kind) -> sorted.put(column, EnumSet.of(kind)));
                writeItems(stream, sorted);
            }
            stream.append("]");
        }
        stream.newline().decrease().append("],").newline();

        stream.appendJsonLabelAndColon("rows").append("[").increase();
        for (int r = 0; r < rows.size(); r++) {
            if (r > 0)
                stream.append(",").newline();
            writeItems(stream, new TreeMap<>(rows.get(r).byColumn));
        }
        stream.newline().decrease().append("]");
        stream.newline().decrease().append("}");
    }

    /** Write a range as [start line, start column, end line, end column]; the end column is inclusive. */
    static void writeSpan(IIndentStream stream, SourcePositionRange range) {
        stream.append("[").append(range.start.line).append(", ").append(range.start.column)
                .append(", ").append(range.end.line).append(", ").append(range.end.column).append("]");
    }

    /** Write a list of [relation, column, kind] items, sorted by column and kind. */
    static void writeItems(IIndentStream stream, TreeMap<Long, EnumSet<Kind>> items) {
        stream.append("[");
        boolean first = true;
        for (Map.Entry<Long, EnumSet<Kind>> e: items.entrySet()) {
            for (Kind kind: e.getValue()) {
                if (!first)
                    stream.append(",");
                first = false;
                long column = e.getKey();
                stream.append("[").append((int) (column >>> 32))
                        .append(",").append((int) column)
                        .append(",\"").append(kind.code).append("\"]");
            }
        }
        stream.append("]");
    }

    /** The lineage of the plan of one view. */
    class ViewAnalysis {
        /** Receives the row sources of every node of the plan */
        final RowSources rows;
        /** Output column sources of each plan node that is already analyzed */
        final Map<RelNode, List<Sources>> done = new IdentityHashMap<>();
        /** For each correlation variable, the sources of the fields of the row that it stands for */
        final Map<CorrelationId, List<Sources>> correlations = new HashMap<>();

        ViewAnalysis(RowSources rows) {
            this.rows = rows;
        }

        List<Sources> analyzeView(CreateViewStatement view) {
            RelRoot root = view.getRoot();
            List<Sources> fields = this.analyze(root.rel);
            // The root may drop fields of the plan, for example ORDER BY keys that SELECT does not list.
            return Linq.map(root.fields, f -> fields.get(f.getKey()));
        }

        List<Sources> analyze(RelNode rel) {
            List<Sources> result = this.done.get(rel);
            if (result != null)
                return result;
            // Correlate binds its variable to the left input only; see correlate()
            if (!(rel instanceof Correlate))
                for (CorrelationId id: rel.getVariablesSet())
                    this.correlations.put(id, this.concatInputs(rel));
            result = this.analyzeNode(rel);
            Utilities.enforce(result.size() == rel.getRowType().getFieldCount());
            this.done.put(rel, result);
            return result;
        }

        List<Sources> concatInputs(RelNode rel) {
            List<Sources> result = new ArrayList<>();
            for (RelNode input: rel.getInputs())
                result.addAll(this.analyze(input));
            return result;
        }

        List<Sources> analyzeNode(RelNode rel) {
            if (rel instanceof TableScan scan)
                return this.scan(scan);
            if (rel instanceof Project project)
                return this.project(project);
            if (rel instanceof Filter filter)
                return this.filter(filter);
            if (rel instanceof Join join)
                return this.join(join);
            if (rel instanceof Correlate correlate)
                return this.correlate(correlate);
            if (rel instanceof Aggregate aggregate)
                return this.aggregate(aggregate);
            if (rel instanceof Window window)
                return this.window(window);
            if (rel instanceof Sort sort)
                return this.sort(sort);
            if (rel instanceof SetOp setOp)
                return this.setOp(setOp);
            if (rel instanceof Uncollect uncollect)
                return this.uncollect(uncollect);
            if (rel instanceof TableFunctionScan function)
                return this.tableFunction(function);
            if (rel instanceof Values)
                return Linq.map(rel.getRowType().getFieldList(), f -> new Sources());
            return this.unknown(rel);
        }

        /** Every output column depends on every input column. */
        List<Sources> unknown(RelNode rel) {
            Sources all = this.union(this.concatInputs(rel), Kind.TRANSFORMATION);
            return Linq.map(rel.getRowType().getFieldList(), f -> all);
        }

        Sources union(List<Sources> fields, Kind outer) {
            Sources result = new Sources();
            for (Sources field: fields)
                result.addComposed(field, outer);
            return result;
        }

        List<Sources> scan(TableScan scan) {
            String name = Utilities.last(scan.getTable().getQualifiedName());
            Relation relation = byName.get(name);
            if (relation == null && name.endsWith(DeclareViewStatement.declSuffix)) {
                // The scan of a recursive view reads its declaration
                String viewName = name.substring(0, name.length() - DeclareViewStatement.declSuffix.length());
                relation = byName.get(viewName);
            }
            List<Sources> result = new ArrayList<>();
            for (int i = 0; i < scan.getRowType().getFieldCount(); i++) {
                Sources sources = new Sources();
                // A relation that is not in the output, such as a system table, has no sources.
                if (relation != null)
                    sources.add(encode(relation.index, i), Kind.IDENTITY);
                result.add(sources);
            }
            return result;
        }

        List<Sources> project(Project project) {
            List<Sources> input = this.analyze(project.getInput());
            return Linq.map(project.getProjects(), e -> this.direct(e, input));
        }

        List<Sources> filter(Filter filter) {
            List<Sources> input = this.analyze(filter.getInput());
            this.indirect(filter.getCondition(), input, Kind.FILTER);
            return input;
        }

        List<Sources> join(Join join) {
            List<Sources> left = this.analyze(join.getLeft());
            List<Sources> both = new ArrayList<>(left);
            both.addAll(this.analyze(join.getRight()));
            this.indirect(join.getCondition(), both, Kind.JOIN);
            if (join instanceof AsofJoin asof)
                this.indirect(asof.getMatchCondition(), both, Kind.JOIN);
            return join.getJoinType().projectsRight() ? both : left;
        }

        List<Sources> correlate(Correlate correlate) {
            List<Sources> left = this.analyze(correlate.getLeft());
            this.correlations.put(correlate.getCorrelationId(), left);
            List<Sources> both = new ArrayList<>(left);
            both.addAll(this.analyze(correlate.getRight()));
            return correlate.getJoinType().projectsRight() ? both : left;
        }

        List<Sources> aggregate(Aggregate aggregate) {
            List<Sources> input = this.analyze(aggregate.getInput());
            List<Sources> result = new ArrayList<>();
            for (int key: aggregate.getGroupSet()) {
                result.add(input.get(key));
                this.rows.add(input.get(key), Kind.GROUP_BY);
            }
            for (AggregateCall call: aggregate.getAggCallList()) {
                Sources sources = new Sources();
                for (int arg: call.getArgList())
                    sources.addComposed(input.get(arg), Kind.AGGREGATION);
                for (RelFieldCollation c: call.getCollation().getFieldCollations())
                    sources.addComposed(input.get(c.getFieldIndex()), Kind.AGGREGATION);
                if (call.distinctKeys != null)
                    for (int key: call.distinctKeys)
                        sources.addComposed(input.get(key), Kind.AGGREGATION);
                if (call.filterArg >= 0)
                    sources.addComposed(input.get(call.filterArg), Kind.CONDITIONAL);
                result.add(sources);
            }
            return result;
        }

        List<Sources> window(Window window) {
            List<Sources> input = this.analyze(window.getInput());
            List<Sources> result = new ArrayList<>(input);
            for (Window.Group group: window.groups) {
                for (int key: group.keys)
                    this.rows.add(input.get(key), Kind.WINDOW);
                for (RelFieldCollation c: group.orderKeys.getFieldCollations())
                    this.rows.add(input.get(c.getFieldIndex()), Kind.WINDOW);
                for (Window.RexWinAggCall call: group.aggCalls) {
                    Sources sources = new Sources();
                    Kind kind = windowCallKind(call);
                    // Operands may also refer to window.constants, which are past the input fields
                    for (RexNode operand: call.getOperands())
                        if (operand instanceof RexInputRef ref && ref.getIndex() < input.size())
                            sources.addComposed(input.get(ref.getIndex()), kind);
                    result.add(sources);
                }
            }
            return result;
        }

        List<Sources> sort(Sort sort) {
            List<Sources> input = this.analyze(sort.getInput());
            for (RelFieldCollation c: sort.getCollation().getFieldCollations())
                this.rows.add(input.get(c.getFieldIndex()), Kind.SORT);
            return input;
        }

        List<Sources> setOp(SetOp setOp) {
            List<List<Sources>> inputs = Linq.map(setOp.getInputs(), this::analyze);
            List<Sources> result = new ArrayList<>();
            int fieldCount = setOp.getRowType().getFieldCount();
            for (int i = 0; i < fieldCount; i++) {
                Sources sources = new Sources();
                result.add(sources);
                if (setOp instanceof Union) {
                    for (List<Sources> input: inputs)
                        sources.addComposed(input.get(i), Kind.IDENTITY);
                } else {
                    // INTERSECT and EXCEPT output values of the first input;
                    // the other inputs decide which rows remain.
                    sources.addComposed(inputs.get(0).get(i), Kind.IDENTITY);
                    for (List<Sources> input: inputs.subList(1, inputs.size()))
                        this.rows.add(input.get(i), Kind.FILTER);
                }
                if (!setOp.all)
                    this.rows.add(sources, Kind.GROUP_BY);
            }
            return result;
        }

        List<Sources> uncollect(Uncollect uncollect) {
            List<Sources> input = this.analyze(uncollect.getInput());
            ImmutableBitSet passthrough = uncollect.getPassthroughFieldIndices();
            ImmutableBitSet collections = uncollect.getCollectionFieldIndices();
            if (collections.isEmpty())
                collections = ImmutableBitSet.range(input.size());
            List<Sources> collectionSources = Linq.map(collections.asList(), input::get);
            // The number of rows depends on the collections
            for (Sources sources: collectionSources)
                this.rows.add(sources, Kind.JOIN);
            List<Sources> result = new ArrayList<>();
            for (int field: passthrough)
                result.add(input.get(field));
            Sources elements = this.union(collectionSources, Kind.TRANSFORMATION);
            while (result.size() < uncollect.getRowType().getFieldCount())
                result.add(elements);
            return result;
        }

        /** TUMBLE and HOP: the input fields, followed by the new fields that the call computes. */
        List<Sources> tableFunction(TableFunctionScan function) {
            List<Sources> input = this.concatInputs(function);
            List<String> inputNames = new ArrayList<>();
            for (RelNode in: function.getInputs())
                inputNames.addAll(in.getRowType().getFieldNames());
            List<String> outputNames = function.getRowType().getFieldNames();
            boolean extendsInput = outputNames.size() >= inputNames.size()
                    && outputNames.subList(0, inputNames.size()).equals(inputNames);
            if (!extendsInput)
                return this.unknown(function);
            Sources computed = this.direct(function.getCall(), input);
            if (computed.byColumn.isEmpty())
                computed = this.union(input, Kind.TRANSFORMATION);
            List<Sources> result = new ArrayList<>(input);
            while (result.size() < outputNames.size())
                result.add(computed);
            return result;
        }

        /** The sources of the value of {@code expression} over a row with fields {@code input}. */
        Sources direct(RexNode expression, List<Sources> input) {
            Sources result = new Sources();
            if (expression instanceof RexInputRef ref) {
                result.addComposed(input.get(ref.getIndex()), Kind.IDENTITY);
            } else {
                this.visitExpression(expression, input, Kind.TRANSFORMATION, result);
            }
            return result;
        }

        /** Add to the row sources the columns that {@code expression} reads. */
        void indirect(RexNode expression, List<Sources> input, Kind kind) {
            Sources sources = new Sources();
            this.visitExpression(expression, input, Kind.TRANSFORMATION, sources);
            this.rows.add(sources, kind);
        }

        void visitExpression(RexNode expression, List<Sources> input, Kind kind, Sources result) {
            if (expression instanceof RexInputRef ref) {
                result.addComposed(input.get(ref.getIndex()), kind);
            } else if (expression instanceof RexFieldAccess access
                    && access.getReferenceExpr() instanceof RexCorrelVariable variable) {
                List<Sources> row = this.correlations.get(variable.id);
                Utilities.enforce(row != null, () -> "Unknown correlation variable " + variable.id);
                result.addComposed(row.get(access.getField().getIndex()), kind);
            } else if (expression instanceof RexSubQuery subQuery) {
                // A subquery that is not decorrelated: its values decide the expression value
                result.addComposed(this.union(this.analyze(subQuery.rel), Kind.TRANSFORMATION), kind);
                for (RexNode operand: subQuery.getOperands())
                    this.visitExpression(operand, input, kind, result);
            } else if (expression instanceof RexOver over) {
                RexWindow window = over.getWindow();
                Sources keys = new Sources();
                for (RexNode key: window.partitionKeys)
                    this.visitExpression(key, input, Kind.TRANSFORMATION, keys);
                for (var key: window.orderKeys)
                    this.visitExpression(key.left, input, Kind.TRANSFORMATION, keys);
                this.rows.add(keys, Kind.WINDOW);
                Kind callKind = kind.compose(windowCallKind(over));
                for (RexNode operand: over.getOperands())
                    this.visitExpression(operand, input, callKind, result);
            } else if (expression instanceof RexCall call) {
                List<RexNode> operands = call.getOperands();
                for (int i = 0; i < operands.size(); i++) {
                    // CASE(cond0, value0, cond1, value1, ..., else)
                    boolean isCondition = call.getKind() == SqlKind.CASE
                            && i % 2 == 0 && i < operands.size() - 1;
                    Kind operandKind = isCondition ? Kind.CONDITIONAL : kind;
                    this.visitExpression(operands.get(i), input, operandKind, result);
                }
            } else if (expression instanceof RexFieldAccess access) {
                this.visitExpression(access.getReferenceExpr(), input, kind, result);
            }
            // Literals, dynamic parameters and other leaves read no columns
        }
    }

    /** Window functions that copy a value of another row compute nothing from it */
    static Kind windowCallKind(RexCall call) {
        return switch (call.getKind()) {
            case LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTH_VALUE -> Kind.TRANSFORMATION;
            default -> Kind.AGGREGATION;
        };
    }
}
