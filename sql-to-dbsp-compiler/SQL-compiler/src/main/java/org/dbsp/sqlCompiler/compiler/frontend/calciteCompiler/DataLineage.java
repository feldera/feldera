package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler;

import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.AsofJoin;
import org.apache.calcite.rel.core.Collect;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinInfo;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.SetOp;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableFunctionScan;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexCorrelVariable;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLambda;
import org.apache.calcite.rex.RexLiteral;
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
import org.dbsp.sqlCompiler.compiler.frontend.connectors.ConnectorLineage;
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
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;

/** Computes table- and column-level data lineage from the Calcite plans of the views.
 *
 * <p>Lineage is one hop: a reference to another table or view in a plan is a {@link TableScan},
 * and the analysis stops there. For each view column the analysis gives the upstream columns
 * that flow into its value ("direct" kinds). For each view it gives the upstream columns that
 * decide which rows the view has ("indirect" kinds).
 *
 * <p>Only the plan nodes that decide the rows of the view give row sources. If the rows of a subtree
 * only decide a value, the row sources of the subtree become column sources of that value, with the
 * same kind. The rules, with the method that applies each one:
 * <ul>
 *     <li>R1, {@link ViewAnalysis#aggregate} and {@link ViewAnalysis#collect}: an aggregate with no
 *     GROUP BY, and a Collect, have one row for any input. The row sources of the input go to each
 *     aggregate column.</li>
 *     <li>R2, {@link #lookupInput}: a join input that only adds values to the rows of the other input,
 *     such as the right input of a decorrelated scalar subquery or a LEFT ASOF JOIN. Its row sources and
 *     the join condition go to the columns of that input. The input must have at most one match for each
 *     row of the other input. {@link #isUnique} decides this from the Calcite metadata, the declared
 *     PRIMARY KEY of a table, and the ROW_NUMBER() = 1 filter of a decorrelated ORDER BY ... LIMIT 1.</li>
 *     <li>R3, {@link #rollupInput}: an aggregate over an aggregate, directly or through a projection. This
 *     is the plan of COUNT(DISTINCT) and of a nested GROUP BY. The inner keys that the outer aggregate does
 *     not group by only decide the values of the outer calls.</li>
 *     <li>R4, {@link ViewAnalysis#markJoinKeyAggregates}: an aggregate with no calls that only removes
 *     duplicate join keys is a part of the join. It changes the kind of its keys, not the sources.</li>
 * </ul>
 *
 * <p>The analysis over-approximates. For a plan node that it does not know, each output
 * column depends on all input columns.
 *
 * <p>Known limits:
 * <ul>
 *     <li>The analysis reads the optimized plan. If the optimizer folds a column to a literal, for
 *     example {@code a} in {@code SELECT a FROM t WHERE a = 5}, the column has no source other than
 *     the filter. For the same reason the kinds can change with the optimization level.</li>
 *     <li>With LIMIT or OFFSET, the columns that are not ORDER BY keys can break ties. They are not
 *     row sources.</li>
 *     <li>R2 knows only the uniqueness that {@link #isUnique} can prove. Example: a LEFT JOIN with another
 *     view that has a GROUP BY on the join key keeps its row sources, because the scan of a view has no
 *     known key.</li>
 *     <li>R3 does not apply when an outer key is computed from inner keys, for example
 *     {@code GROUP BY b + 1} over {@code GROUP BY b, c}.</li>
 * </ul> */
public class DataLineage {
    /** How an upstream column contributes to a column or to the rows of a view.
     *
     * <p>The codes "type:subtype" follow the OpenLineage transformation types. The type "D" (direct)
     * means that the upstream value flows into the column value. The type "I" (indirect) means that the
     * upstream value decides which rows there are, or decides the column value only through a condition.
     * The module documentation in crates/ir/src/lineage.rs defines the JSON format.
     * <pre>
     * Code  Kind            The upstream column...
     * D:I   IDENTITY        is copied into the column without change
     * D:T   TRANSFORMATION  is an operand of an expression that computes the column
     * D:A   AGGREGATION     is an operand of an aggregate that computes the column
     * I:C   CONDITIONAL     decides the column value only through a condition
     * I:F   FILTER          is in a filter condition (WHERE, HAVING), or in a later INTERSECT or EXCEPT input
     * I:J   JOIN            is in a join condition, or is a collection that UNNEST expands
     * I:G   GROUP_BY        is a GROUP BY or SELECT DISTINCT key, or a column of a DISTINCT set operation
     * I:S   SORT            is an ORDER BY key of a query with LIMIT or OFFSET
     * I:W   WINDOW          is a PARTITION BY or ORDER BY key of a window
     * </pre>
     * A column source can have an indirect kind other than I:C, when the rows of a subtree only decide the
     * column value. The declaration order is the order of the "kinds" table in the JSON output. */
    public enum Kind {
        // Must stay first: an edge with no kind index has the kind at index 0.
        IDENTITY("D:I"),
        TRANSFORMATION("D:T"),
        AGGREGATION("D:A"),
        CONDITIONAL("I:C"),
        FILTER("I:F"),
        JOIN("I:J"),
        GROUP_BY("I:G"),
        SORT("I:S"),
        WINDOW("I:W");

        final String code;

        Kind(String code) {
            this.code = code;
        }

        boolean isDirect() {
            return this.code.startsWith("D:");
        }

        /** The kind of an upstream column of an input column, seen through an expression of kind {@code this}.
         * An indirect kind stays indirect. */
        Kind compose(Kind inner) {
            if (!inner.isDirect())
                return inner;
            if (!this.isDirect())
                return this;
            return stronger(this, inner);
        }

        /** The kind to keep when an upstream column has two kinds for one column. A direct kind is stronger
         * than an indirect kind. Else the kind that is later in the declaration order is stronger. */
        static Kind stronger(Kind left, Kind right) {
            if (left.isDirect() != right.isDirect())
                return left.isDirect() ? left : right;
            return left.ordinal() >= right.ordinal() ? left : right;
        }
    }

    /** Receives the upstream columns that decide which rows a plan node has. The analysis swaps the sink
     * to redirect the row sources of a subtree to {@link Sources}. See the rules R1 to R4 in the class
     * documentation. */
    interface RowSink {
        void addRows(Sources sources, Kind kind);
    }

    /** The upstream columns of one column. Maps each upstream column, encoded with {@link #encode},
     * to its strongest kind.
     *
     * <p>As a {@link RowSink}, it collects the row sources of a subtree whose rows only decide values. */
    static final class Sources implements RowSink {
        final Map<Long, Kind> byColumn = new HashMap<>();

        void add(long column, Kind kind) {
            this.byColumn.merge(column, kind, Kind::stronger);
        }

        /** Add all sources of {@code other}, seen through an expression of kind {@code outer}. */
        void addComposed(Sources other, Kind outer) {
            for (Map.Entry<Long, Kind> e: other.byColumn.entrySet())
                this.add(e.getKey(), outer.compose(e.getValue()));
        }

        /** Add all sources of {@code other} with their kinds. */
        void addAll(Sources other) {
            this.addComposed(other, Kind.IDENTITY);
        }

        @Override
        public void addRows(Sources sources, Kind kind) {
            for (long column: sources.byColumn.keySet())
                this.add(column, kind);
        }

        /** New sources with the sources of {@code left} and {@code right}. */
        static Sources merge(Sources left, Sources right) {
            Sources result = new Sources();
            result.addAll(left);
            result.addAll(right);
            return result;
        }
    }

    /** The upstream columns that decide the rows of one view, each with the set of its kinds. */
    static final class RowSources implements RowSink {
        final Map<Long, EnumSet<Kind>> byColumn = new HashMap<>();

        @Override
        public void addRows(Sources sources, Kind kind) {
            for (long column: sources.byColumn.keySet())
                this.byColumn.computeIfAbsent(column, k -> EnumSet.noneOf(Kind.class)).add(kind);
        }
    }

    /** A table or view of the program.
     * @param index       Position in {@link #relations} and in the JSON output.
     * @param kind        "table", "view", "local_view" or "system".
     * @param view        The view statement, or null for a table or a system relation.
     * @param span       Source range of the name in the CREATE statement, or null if unknown.
     * @param columnSpans Parallel to {@code columns}. A null item is a column with no known source range.
     *                    Empty if {@code span} is null.
     * @param connectors  The connectors of the relation, in declaration order.
     * @param primaryKey  The columns of the declared PRIMARY KEY. Empty if there is none. */
    record Relation(int index, String name, String kind, List<String> columns,
                    @Nullable CreateViewStatement view,
                    @Nullable SourcePositionRange span,
                    List<SourcePositionRange> columnSpans,
                    List<ConnectorLineage.Entry> connectors,
                    ImmutableBitSet primaryKey) {}

    final List<Relation> relations = new ArrayList<>();
    final Map<String, Relation> byName = new HashMap<>();
    /** The relations that the system declares, by name. The analysis adds one to {@link #relations}
     * when a view reads it. */
    final Map<String, CreateRelationStatement> systemRelations = new HashMap<>();

    /** @param declared All tables and views of the program, in declaration order.
     *  @param system   The tables and views that the system declares, such as ERROR_VIEW. */
    public DataLineage(List<CreateRelationStatement> declared, List<CreateRelationStatement> system) {
        for (CreateRelationStatement statement: system)
            this.systemRelations.put(statement.getName().name(), statement);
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
            List<ConnectorLineage.Entry> connectors = ConnectorLineage.extract(statement.getProperties());
            Relation relation = new Relation(this.relations.size(), statement.getName().name(), kind,
                    columns, view, span, columnSpans, connectors, ImmutableBitSet.of(statement.getPrimaryKeyColumns()));
            this.addRelation(relation);
        }
    }

    /** The relation that {@code scan} reads, or null if it is not a relation of the lineage. */
    @Nullable
    Relation scannedRelation(TableScan scan) {
        String name = Utilities.last(scan.getTable().getQualifiedName());
        Relation relation = this.lookupRelation(name);
        if (relation == null && name.endsWith(DeclareViewStatement.declSuffix)) {
            // The scan of a recursive view reads its declaration.
            String viewName = name.substring(0, name.length() - DeclareViewStatement.declSuffix.length());
            relation = this.lookupRelation(viewName);
        }
        return relation;
    }

    void addRelation(Relation relation) {
        this.relations.add(relation);
        this.byName.put(relation.name, relation);
    }

    /** The relation with this name. Adds the system relation with this name on first use.
     * Null if there is no such relation. */
    @Nullable
    Relation lookupRelation(String name) {
        Relation relation = this.byName.get(name);
        if (relation != null)
            return relation;
        CreateRelationStatement system = this.systemRelations.get(name);
        if (system == null)
            return null;
        relation = new Relation(this.relations.size(), name, "system",
                Linq.map(system.getColumns(), c -> c.getName().name()), null, null, List.of(), List.of(),
                ImmutableBitSet.of(system.getPrimaryKeyColumns()));
        this.addRelation(relation);
        return relation;
    }

    /** The source range of {@code node}, or null if the range is not valid. */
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
            // Skip the constraints, so that the order is the same as in the column metadata.
            for (SqlNode item: table.columnsOrForeignKeys) {
                if (item instanceof SqlExtendedColumnDeclaration column)
                    result.add(validRange(column.name));
            }
        } else if (sql instanceof SqlCreateView view) {
            result.addAll(viewColumnSpans(view));
        }
        // If the counts do not agree, use null for each column, so that the list stays parallel to the columns.
        if (result.size() != columnCount) {
            result.clear();
            for (int i = 0; i < columnCount; i++)
                result.add(null);
        }
        return result;
    }

    /** Ranges of the columns of a view. Uses the explicit column list if there is one, else the select
     * list of the query. Empty if the select list has a star that the validator did not expand. */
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
        // The validator expands a star in place, and gives each expanded item the range of the star.
        List<SourcePositionRange> result = new ArrayList<>();
        for (SqlNode item: items)
            result.add(validRange(item));
        return result;
    }

    /** Packs a relation index and a column index into one map key. */
    static long encode(int relation, int column) {
        return ((long) relation << 32) | column;
    }

    static int relationOf(long encodedColumn) {
        return (int) (encodedColumn >>> 32);
    }

    static int columnOf(long encodedColumn) {
        return (int) encodedColumn;
    }

    /** The relations in {@code reads}, other than {@code view}, that give no column source and no row
     * source to {@code view}. In index order. */
    static List<Integer> rowOnlyReads(int view, Set<Integer> reads,
                                      List<Sources> columns, RowSources rows) {
        Set<Integer> covered = new HashSet<>();
        for (Sources sources: columns)
            for (long column: sources.byColumn.keySet())
                covered.add(relationOf(column));
        for (long column: rows.byColumn.keySet())
            covered.add(relationOf(column));
        List<Integer> result = new ArrayList<>();
        for (int source: reads)
            if (source != view && !covered.contains(source))
                result.add(source);
        return result;
    }

    /** The lineage of all relations.
     * @param columns      Parallel to {@link #relations}. The sources of each column. Empty sources for a table.
     * @param rows         Parallel to {@link #relations}. The row sources of each relation.
     * @param rowOnlyReads Pairs [view, source]. The view reads the source, but no item of {@code columns}
     *                     or {@code rows} comes from the source. Example: {@code SELECT COUNT(*) FROM source}. */
    record Lineage(List<List<Sources>> columns, List<RowSources> rows, List<int[]> rowOnlyReads) {}

    /** Analyze the plan of each view. */
    Lineage analyzeAll() {
        Lineage result = new Lineage(new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
        // The analysis appends the system relations that the views read, so the size can grow in the loop.
        for (int i = 0; i < this.relations.size(); i++) {
            Relation relation = this.relations.get(i);
            RowSources rowSources = new RowSources();
            List<Sources> columnSources;
            if (relation.view == null) {
                columnSources = Linq.map(relation.columns, c -> new Sources());
            } else {
                ViewAnalysis analysis = new ViewAnalysis(rowSources);
                columnSources = analysis.analyzeView(relation.view);
                for (int source: rowOnlyReads(relation.index, analysis.reads, columnSources, rowSources))
                    result.rowOnlyReads.add(new int[] { relation.index, source });
            }
            result.columns.add(columnSources);
            result.rows.add(rowSources);
        }
        return result;
    }

    /** The [major, minor] version of the JSON format. It must match the version that
     * crates/ir/src/lineage.rs documents and reads. */
    static final String FORMAT_VERSION = "[1, 0]";

    /** Write the lineage of all relations as a JSON object. The struct {@code Lineage} in
     * crates/ir/src/lineage.rs reads this object and documents its format. */
    public void writeJson(IIndentStream stream) {
        Lineage lineage = this.analyzeAll();
        stream.append("{").increase();
        stream.appendJsonLabelAndColon("version").append(FORMAT_VERSION).append(",").newline();
        // An edge gives its kind as an index in this table. Index 0 must stay "D:I", see writeItems().
        stream.appendJsonLabelAndColon("kinds")
                .append(quotedList(Linq.map(List.of(Kind.values()), k -> k.code))).append(",").newline();
        stream.appendJsonLabelAndColon("relations").append("[").increase();
        writeSeparated(stream, ",\n", this.relations, relation -> writeRelation(stream, relation));
        stream.newline().decrease().append("],").newline();

        stream.appendJsonLabelAndColon("columns").append("[").increase();
        writeSeparated(stream, ",\n", lineage.columns, relationColumns -> {
            stream.append("[");
            writeSeparated(stream, ", ", relationColumns, sources -> {
                TreeMap<Long, EnumSet<Kind>> sorted = new TreeMap<>();
                sources.byColumn.forEach((column, kind) -> sorted.put(column, EnumSet.of(kind)));
                writeItems(stream, sorted);
            });
            stream.append("]");
        });
        stream.newline().decrease().append("],").newline();

        stream.appendJsonLabelAndColon("rows").append("[").increase();
        writeSeparated(stream, ",\n", lineage.rows, rows -> writeItems(stream, new TreeMap<>(rows.byColumn)));
        stream.newline().decrease().append("],").newline();

        stream.appendJsonLabelAndColon("connectors").append("[").increase();
        writeSeparated(stream, ",\n", this.relations, relation -> {
            stream.append("[");
            writeSeparated(stream, ", ", relation.connectors, connector -> writeConnector(stream, connector));
            stream.append("]");
        });
        stream.newline().decrease().append("]");

        // Omit the key when the list is empty. The reader in crates/ir/src/lineage.rs uses an empty list as default.
        if (!lineage.rowOnlyReads.isEmpty()) {
            stream.append(",").newline();
            stream.appendJsonLabelAndColon("row_only_reads").append("[");
            writeSeparated(stream, ", ", lineage.rowOnlyReads,
                    pair -> stream.append("[").append(pair[0]).append(",").append(pair[1]).append("]"));
            stream.append("]");
        }
        stream.newline().decrease().append("}");
    }

    static <T> void writeSeparated(IIndentStream stream, String separator, List<T> items, Consumer<T> writeItem) {
        for (int i = 0; i < items.size(); i++) {
            if (i > 0)
                stream.append(separator);
            writeItem.accept(items.get(i));
        }
    }

    /** A JSON array of strings, on one line. */
    static String quotedList(List<String> strings) {
        return "[" + String.join(", ", Linq.map(strings, s -> Utilities.doubleQuote(s, false))) + "]";
    }

    /** Write one relation as a JSON object. The spans are not written if they are not known. */
    static void writeRelation(IIndentStream stream, Relation relation) {
        stream.append("{\"name\": ").append(Utilities.doubleQuote(relation.name, false))
                .append(", \"kind\": ").append(Utilities.doubleQuote(relation.kind, false))
                .append(", \"columns\": ").append(quotedList(relation.columns));
        if (relation.span != null) {
            stream.append(", \"span\": ");
            writeSpan(stream, relation.span, 0);
            stream.append(", \"column_spans\": [");
            // Each column span is relative to the previous column span. The first is relative to the relation span.
            int previousLine = relation.span.start.line;
            for (int i = 0; i < relation.columnSpans.size(); i++) {
                SourcePositionRange columnSpan = relation.columnSpans.get(i);
                if (i > 0)
                    stream.append(", ");
                if (columnSpan == null) {
                    stream.append("null");
                } else {
                    writeSpan(stream, columnSpan, previousLine);
                    previousLine = columnSpan.start.line;
                }
            }
            stream.append("]");
        }
        stream.append("}");
    }

    /** Write one connector as a JSON object. Optional fields that are null are not written. */
    static void writeConnector(IIndentStream stream, ConnectorLineage.Entry connector) {
        stream.append("{\"name\": ").append(Utilities.doubleQuote(connector.name(), false))
                .append(", \"transport\": ").append(Utilities.doubleQuote(connector.transport(), false));
        if (connector.format() != null)
            stream.append(", \"format\": ").append(Utilities.doubleQuote(connector.format(), false));
        stream.append(", \"external\": ").append(connector.external());
        if (!connector.labels().isEmpty())
            stream.append(", \"labels\": ").append(quotedList(connector.labels()));
        if (connector.endpoint() != null)
            stream.append(", \"endpoint\": ").append(Utilities.doubleQuote(connector.endpoint(), false));
        if (connector.origin() != null)
            stream.append(", \"origin\": ").append(Utilities.doubleQuote(connector.origin(), false));
        if (connector.span() != null) {
            stream.append(", \"span\": ");
            writeSpan(stream, connector.span(), 0);
        }
        stream.append("}");
    }

    /** Write a range in the span encoding of crates/ir/src/lineage.rs. The caller gives {@code baseLine}. */
    static void writeSpan(IIndentStream stream, SourcePositionRange range, int baseLine) {
        stream.append("[").append(range.start.line - baseLine).append(", ").append(range.start.column)
                .append(", ").append(range.end.line - range.start.line).append(", ").append(range.end.column)
                .append("]");
    }

    /** Write a list of [relation, column, kind index] items, sorted by column and kind. The kind index
     * points into the "kinds" table. It is left out when it is 0. */
    static void writeItems(IIndentStream stream, TreeMap<Long, EnumSet<Kind>> items) {
        stream.append("[");
        boolean first = true;
        for (Map.Entry<Long, EnumSet<Kind>> e: items.entrySet()) {
            for (Kind kind: e.getValue()) {
                if (!first)
                    stream.append(",");
                first = false;
                long column = e.getKey();
                stream.append("[").append(relationOf(column)).append(",").append(columnOf(column));
                if (kind.ordinal() != 0)
                    stream.append(",").append(kind.ordinal());
                stream.append("]");
            }
        }
        stream.append("]");
    }

    /** The lineage of the plan of one view. */
    class ViewAnalysis {
        /** Receives the row sources of the plan node in analysis. At the root, the row sources of the view.
         * {@link #analyzeInto} swaps it. */
        RowSink rows;
        /** For each row sink, the output column sources of each plan node that is already analyzed
         * with that sink. A node can be in the plan more than once, with different sinks. */
        final Map<RowSink, Map<RelNode, List<Sources>>> done = new IdentityHashMap<>();
        /** For each correlation variable, the sources of the fields of the row that the variable stands for. */
        final Map<CorrelationId, List<Sources>> correlations = new HashMap<>();
        /** The index of every relation of the program that the plan scans, in index order. */
        final Set<Integer> reads = new TreeSet<>();
        /** The kind of the group keys of an aggregate, if not GROUP_BY. See rule R4 and {@link #markJoinKeyAggregates}. */
        final Map<Aggregate, Kind> keyKinds = new IdentityHashMap<>();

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
            Map<RelNode, List<Sources>> done = this.done.computeIfAbsent(this.rows, k -> new IdentityHashMap<>());
            List<Sources> result = done.get(rel);
            if (result != null)
                return result;
            // A node binds each of its variables to a row of all its inputs.
            // A Correlate binds its variable to the left input only. See correlate().
            if (!(rel instanceof Correlate))
                for (CorrelationId id: rel.getVariablesSet())
                    this.correlations.put(id, this.concatInputs(rel));
            result = this.analyzeNode(rel);
            Utilities.enforce(result.size() == rel.getRowType().getFieldCount());
            done.put(rel, result);
            return result;
        }

        /** Analyze {@code rel} with {@code sink} as the receiver of its row sources. */
        List<Sources> analyzeInto(RelNode rel, RowSink sink) {
            RowSink outer = this.rows;
            this.rows = sink;
            try {
                return this.analyze(rel);
            } finally {
                this.rows = outer;
            }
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
                return this.aggregate(aggregate, aggregate.getGroupSet(), this.rows);
            if (rel instanceof Collect collect)
                return this.collect(collect);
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

        /** The sources of all {@code fields} in one set, seen through an expression of kind {@code outer}. */
        Sources union(List<Sources> fields, Kind outer) {
            Sources result = new Sources();
            for (Sources field: fields)
                result.addComposed(field, outer);
            return result;
        }

        List<Sources> scan(TableScan scan) {
            Relation relation = scannedRelation(scan);
            if (relation != null)
                this.reads.add(relation.index);
            List<Sources> result = new ArrayList<>();
            for (int i = 0; i < scan.getRowType().getFieldCount(); i++) {
                Sources sources = new Sources();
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
            this.indirect(filter.getCondition(), input, Kind.FILTER, this.rows);
            return input;
        }

        /** Applies rule R2 of the class documentation: if {@link #lookupInput} finds an input, the row sources
         * of that input and of the join conditions decide only the values of its columns. */
        List<Sources> join(Join join) {
            int lookupInput = lookupInput(join);
            this.markJoinKeyAggregates(join);
            Sources lookupRows = new Sources();
            List<List<Sources>> inputs = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                RelNode input = join.getInput(i);
                inputs.add(i == lookupInput ? this.analyzeInto(input, lookupRows) : this.analyze(input));
            }
            List<Sources> both = new ArrayList<>(inputs.get(0));
            both.addAll(inputs.get(1));
            RowSink conditionSink = lookupInput < 0 ? this.rows : lookupRows;
            this.indirect(join.getCondition(), both, Kind.JOIN, conditionSink);
            if (join instanceof AsofJoin asof)
                this.indirect(asof.getMatchCondition(), both, Kind.JOIN, conditionSink);
            if (lookupInput >= 0)
                inputs.set(lookupInput, Linq.map(inputs.get(lookupInput), s -> Sources.merge(s, lookupRows)));
            List<Sources> result = new ArrayList<>(inputs.get(0));
            if (join.getJoinType().projectsRight())
                result.addAll(inputs.get(1));
            return result;
        }

        /** The rewrites of IN, EXISTS and correlated subqueries join with an aggregate that only removes
         * duplicate join keys. The keys of such an aggregate are a part of the join. Give them the kind JOIN. */
        void markJoinKeyAggregates(Join join) {
            JoinInfo info = join.analyzeCondition();
            List<ImmutableBitSet> keys = List.of(info.leftSet(), info.rightSet());
            for (int i = 0; i < 2; i++) {
                RelNode input = join.getInput(i);
                if (keys.get(i).isEmpty() || !isUnique(input, keys.get(i)))
                    continue;
                // Look through the projections that the rewrite adds, such as (x, TRUE AS i).
                while (input instanceof Project project && Linq.all(project.getProjects(),
                        e -> e instanceof RexInputRef || e instanceof RexLiteral))
                    input = project.getInput();
                if (input instanceof Aggregate aggregate && aggregate.getAggCallList().isEmpty())
                    this.keyKinds.put(aggregate, Kind.JOIN);
            }
        }

        List<Sources> correlate(Correlate correlate) {
            List<Sources> left = this.analyze(correlate.getLeft());
            this.correlations.put(correlate.getCorrelationId(), left);
            List<Sources> both = new ArrayList<>(left);
            both.addAll(this.analyze(correlate.getRight()));
            return correlate.getJoinType().projectsRight() ? both : left;
        }

        /** The lineage of an aggregate. Applies rules R1 and R3 of the class documentation.
         *
         * @param rowKeys   The group keys that give row sources to {@link #rows}.
         * @param otherKeys Receives the row sources of the other group keys. */
        List<Sources> aggregate(Aggregate aggregate, ImmutableBitSet rowKeys, RowSink otherKeys) {
            boolean isScalar = aggregate.getGroupType() == Aggregate.Group.SIMPLE && aggregate.getGroupSet().isEmpty();
            Sources inputRows = new Sources();
            Sources innerKeys = new Sources();
            Rollup rollup = rollupInput(aggregate);
            List<Sources> input;
            if (isScalar) {
                input = this.analyzeInto(aggregate.getInput(), inputRows);
            } else if (rollup != null) {
                // The keys of the inner aggregate that this aggregate does not group by only decide the
                // aggregate values. This is the plan of COUNT(DISTINCT x), or a nested GROUP BY.
                List<Integer> innerKeyColumns = rollup.inner.getGroupSet().asList();
                ImmutableBitSet innerRowKeys = ImmutableBitSet.of(Linq.map(aggregate.getGroupSet().asList(),
                        k -> innerKeyColumns.get(rollup.innerField(k))));
                List<Sources> innerOutput = this.aggregate(rollup.inner, innerRowKeys, innerKeys);
                input = rollup.project == null ? innerOutput
                        : Linq.map(rollup.project.getProjects(), e -> this.direct(e, innerOutput));
            } else {
                input = this.analyze(aggregate.getInput());
            }

            List<Sources> result = new ArrayList<>();
            Kind keyKind = this.keyKinds.getOrDefault(aggregate, Kind.GROUP_BY);
            for (int key: aggregate.getGroupSet()) {
                result.add(input.get(key));
                (rowKeys.get(key) ? this.rows : otherKeys).addRows(input.get(key), keyKind);
            }
            boolean innerKeysUsed = false;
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
                sources.addAll(inputRows);
                if (rollup != null && !rollup.isRollup(call)) {
                    sources.addAll(innerKeys);
                    innerKeysUsed = true;
                }
                result.add(sources);
            }
            if (!innerKeysUsed)
                // No value depends on the inner keys, but they still decide the multiplicity of the rows.
                for (Map.Entry<Long, Kind> e: innerKeys.byColumn.entrySet())
                    this.rows.addRows(single(e.getKey()), e.getValue());
            return result;
        }

        /** A Collect has one row for any input, like an aggregate with no GROUP BY (rule R1). */
        List<Sources> collect(Collect collect) {
            Sources inputRows = new Sources();
            List<Sources> input = this.analyzeInto(collect.getInput(), inputRows);
            Sources result = this.union(input, Kind.AGGREGATION);
            result.addAll(inputRows);
            return List.of(result);
        }

        List<Sources> window(Window window) {
            List<Sources> input = this.analyze(window.getInput());
            List<Sources> result = new ArrayList<>(input);
            for (Window.Group group: window.groups) {
                for (int key: group.keys)
                    this.rows.addRows(input.get(key), Kind.WINDOW);
                for (RelFieldCollation c: group.orderKeys.getFieldCollations())
                    this.rows.addRows(input.get(c.getFieldIndex()), Kind.WINDOW);
                for (Window.RexWinAggCall call: group.aggCalls) {
                    Sources sources = new Sources();
                    Kind kind = windowCallKind(call);
                    // Operands may also refer to window.constants, which are past the input fields.
                    for (RexNode operand: call.getOperands())
                        if (operand instanceof RexInputRef ref && ref.getIndex() < input.size())
                            sources.addComposed(input.get(ref.getIndex()), kind);
                    result.add(sources);
                }
            }
            return result;
        }

        /** Without LIMIT or OFFSET, ORDER BY does not decide which rows there are. The pipelines also
         * compile with --ignoreOrder, which drops such an ORDER BY. */
        List<Sources> sort(Sort sort) {
            List<Sources> input = this.analyze(sort.getInput());
            if (sort.fetch != null || sort.offset != null)
                for (RelFieldCollation c: sort.getCollation().getFieldCollations())
                    this.rows.addRows(input.get(c.getFieldIndex()), Kind.SORT);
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
                    // INTERSECT and EXCEPT output values of the first input.
                    // The other inputs decide which rows remain.
                    sources.addComposed(inputs.get(0).get(i), Kind.IDENTITY);
                    for (List<Sources> input: inputs.subList(1, inputs.size()))
                        this.rows.addRows(input.get(i), Kind.FILTER);
                }
                if (!setOp.all)
                    this.rows.addRows(sources, Kind.GROUP_BY);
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
            // The number of rows depends on the collections.
            for (Sources sources: collectionSources)
                this.rows.addRows(sources, Kind.JOIN);
            List<Sources> result = new ArrayList<>();
            for (int field: passthrough)
                result.add(input.get(field));
            Sources elements = this.union(collectionSources, Kind.TRANSFORMATION);
            while (result.size() < uncollect.getRowType().getFieldCount())
                result.add(elements);
            return result;
        }

        /** A table function such as TUMBLE or HOP. The output has the input fields, followed by the fields
         * that the call computes. For an output with another shape, see {@link #unknown}. */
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

        /** Add to {@code sink} the columns that {@code expression} reads, with kind {@code kind}. */
        void indirect(RexNode expression, List<Sources> input, Kind kind, RowSink sink) {
            Sources sources = new Sources();
            this.visitExpression(expression, input, Kind.TRANSFORMATION, sources);
            sink.addRows(sources, kind);
        }

        /** Add to {@code result} the columns that {@code expression} reads, seen through an expression of kind
         * {@code kind}. Also adds the keys of each window function to the row sources. */
        void visitExpression(RexNode expression, List<Sources> input, Kind kind, Sources result) {
            if (expression instanceof RexInputRef ref) {
                result.addComposed(input.get(ref.getIndex()), kind);
            } else if (expression instanceof RexFieldAccess access
                    && access.getReferenceExpr() instanceof RexCorrelVariable variable) {
                List<Sources> row = this.correlations.get(variable.id);
                Utilities.enforce(row != null, () -> "Unknown correlation variable " + variable.id);
                result.addComposed(row.get(access.getField().getIndex()), kind);
            } else if (expression instanceof RexSubQuery subQuery) {
                // The values and the rows of a subquery that is not decorrelated decide the expression value.
                Sources subQueryRows = new Sources();
                Sources values = this.union(this.analyzeInto(subQuery.rel, subQueryRows), Kind.TRANSFORMATION);
                values.addAll(subQueryRows);
                result.addComposed(values, kind);
                for (RexNode operand: subQuery.getOperands())
                    this.visitExpression(operand, input, kind, result);
            } else if (expression instanceof RexOver over) {
                RexWindow window = over.getWindow();
                Sources keys = new Sources();
                for (RexNode key: window.partitionKeys)
                    this.visitExpression(key, input, Kind.TRANSFORMATION, keys);
                for (var key: window.orderKeys)
                    this.visitExpression(key.left, input, Kind.TRANSFORMATION, keys);
                this.rows.addRows(keys, Kind.WINDOW);
                Kind callKind = kind.compose(windowCallKind(over));
                for (RexNode operand: over.getOperands())
                    this.visitExpression(operand, input, callKind, result);
            } else if (expression instanceof RexCall call) {
                List<RexNode> operands = call.getOperands();
                for (int i = 0; i < operands.size(); i++) {
                    Kind operandKind = isCondition(call, i) ? Kind.CONDITIONAL : kind;
                    this.visitExpression(operands.get(i), input, operandKind, result);
                }
            } else if (expression instanceof RexLambda lambda) {
                // The body can read columns of the row. The lambda parameters are not columns.
                this.visitExpression(lambda.getExpression(), input, kind, result);
            } else if (expression instanceof RexFieldAccess access) {
                this.visitExpression(access.getReferenceExpr(), input, kind, result);
            }
            // Literals, dynamic parameters and other leaves read no columns.
        }
    }

    /** Sources with one column of kind IDENTITY. */
    static Sources single(long column) {
        Sources result = new Sources();
        result.add(column, Kind.IDENTITY);
        return result;
    }

    /** True if operand {@code i} of {@code call} decides the value only through a condition. */
    static boolean isCondition(RexCall call, int i) {
        int count = call.getOperands().size();
        return switch (call.getKind()) {
            // CASE(cond0, value0, cond1, value1, ..., else)
            case CASE -> i % 2 == 0 && i < count - 1;
            // NULLIF(value, other) is value, or NULL when value = other.
            case NULLIF -> i > 0;
            default -> false;
        };
    }

    /** The input of {@code join} that only adds values to the rows of the other input: 0 for the left
     * input, 1 for the right input, or -1 if there is no such input. Such an input has at most one match
     * for each row of the other input, and the join keeps the rows that have no match. */
    int lookupInput(Join join) {
        JoinRelType type = join.getJoinType();
        if (join instanceof AsofJoin)
            // An ASOF join has at most one match for each left row.
            return type == JoinRelType.LEFT_ASOF ? 1 : -1;
        JoinInfo info = join.analyzeCondition();
        return switch (type) {
            case LEFT -> this.isUnique(join.getRight(), info.rightSet()) ? 1 : -1;
            case RIGHT -> this.isUnique(join.getLeft(), info.leftSet()) ? 0 : -1;
            case INNER -> {
                // A cross join with an input of exactly one row, such as an aggregate with no GROUP BY.
                if (!join.getCondition().isAlwaysTrue())
                    yield -1;
                if (hasOneRow(join.getRight()))
                    yield 1;
                yield hasOneRow(join.getLeft()) ? 0 : -1;
            }
            default -> -1;
        };
    }

    /** True if {@code rel} has at most one row for each value of the columns {@code keys}, or at most one
     * row if {@code keys} is empty. Uses the Calcite metadata, and also two facts that Calcite does not
     * know: the declared primary keys, and the plan of ORDER BY ... LIMIT 1 in a correlated subquery. */
    boolean isUnique(RelNode rel, ImmutableBitSet keys) {
        RelMetadataQuery mq = rel.getCluster().getMetadataQuery();
        if (keys.isEmpty()) {
            Double max = mq.getMaxRowCount(rel);
            if (max != null && max <= 1)
                return true;
        } else if (Boolean.TRUE.equals(mq.areColumnsUnique(rel, keys))) {
            return true;
        }
        // Each case below has the rows of its input, or fewer of them.
        if (rel instanceof TableScan scan) {
            Relation relation = this.scannedRelation(scan);
            return relation != null && !relation.primaryKey.isEmpty() && keys.contains(relation.primaryKey);
        } else if (rel instanceof Project project) {
            // The input columns that the keys copy decide the keys.
            List<Integer> copied = new ArrayList<>();
            for (int key: keys)
                if (project.getProjects().get(key) instanceof RexInputRef ref)
                    copied.add(ref.getIndex());
            return this.isUnique(project.getInput(), ImmutableBitSet.of(copied));
        } else if (rel instanceof Filter filter) {
            return keepsFirstRowNumber(filter, keys) || this.isUnique(filter.getInput(), keys);
        } else if (rel instanceof Sort sort) {
            return this.isUnique(sort.getInput(), keys);
        } else if (rel instanceof Window window) {
            int inputCount = window.getInput().getRowType().getFieldCount();
            return this.isUnique(window.getInput(), keys.intersect(ImmutableBitSet.range(inputCount)));
        }
        return false;
    }

    /** True if {@code filter} keeps only the rows with ROW_NUMBER() = 1 of a window whose PARTITION BY keys
     * are in {@code keys}. Then it keeps at most one row for each value of {@code keys}. */
    static boolean keepsFirstRowNumber(Filter filter, ImmutableBitSet keys) {
        if (!(filter.getInput() instanceof Window window))
            return false;
        for (RexNode conjunct: RelOptUtil.conjunctions(filter.getCondition())) {
            if (conjunct instanceof RexCall call && call.getOperands().size() == 2
                    && call.getOperands().get(0) instanceof RexInputRef ref
                    && call.getOperands().get(1) instanceof RexLiteral literal
                    && isRowNumberOverKeys(window, ref.getIndex(), keys)) {
                Long bound = literal.getValueAs(Long.class);
                boolean keepsOnlyFirst = bound != null && switch (call.getKind()) {
                    case EQUALS, LESS_THAN_OR_EQUAL -> bound == 1;
                    case LESS_THAN -> bound == 2;
                    default -> false;
                };
                if (keepsOnlyFirst)
                    return true;
            }
        }
        return false;
    }

    /** True if output field {@code field} of {@code window} is a ROW_NUMBER() whose PARTITION BY keys
     * are in {@code keys}. */
    static boolean isRowNumberOverKeys(Window window, int field, ImmutableBitSet keys) {
        int index = window.getInput().getRowType().getFieldCount();
        for (Window.Group group: window.groups) {
            for (Window.RexWinAggCall call: group.aggCalls) {
                if (index == field)
                    return call.getKind() == SqlKind.ROW_NUMBER && keys.contains(group.keys);
                index++;
            }
        }
        return false;
    }

    static boolean hasOneRow(RelNode input) {
        RelMetadataQuery mq = input.getCluster().getMetadataQuery();
        Double min = mq.getMinRowCount(input);
        Double max = mq.getMaxRowCount(input);
        return min != null && max != null && min >= 1 && max <= 1;
    }

    /** An aggregate {@code inner} under an outer aggregate, with an optional projection between them.
     * The keys of {@code inner} include the keys of the outer aggregate. See rule R3. */
    record Rollup(Aggregate inner, @Nullable Project project) {
        /** The output field of {@code inner} that input field {@code field} of the outer aggregate copies,
         * or -1 if the projection computes the field. */
        int innerField(int field) {
            if (this.project == null)
                return field;
            return this.project.getProjects().get(field) instanceof RexInputRef ref ? ref.getIndex() : -1;
        }

        /** True if {@code call} of the outer aggregate combines values of {@code inner} with the same result
         * for any grouping of {@code inner}. Example: SUM over SUM or COUNT, MIN over MIN. */
        boolean isRollup(AggregateCall call) {
            if (call.isDistinct() || call.filterArg >= 0 || call.getArgList().size() != 1)
                return false;
            int field = this.innerField(call.getArgList().get(0));
            if (field < this.inner.getGroupCount())
                return false;
            AggregateCall innerCall = this.inner.getAggCallList().get(field - this.inner.getGroupCount());
            if (innerCall.isDistinct())
                return false;
            SqlKind innerKind = innerCall.getAggregation().getKind();
            return switch (call.getAggregation().getKind()) {
                case SUM, SUM0 -> innerKind == SqlKind.SUM || innerKind == SqlKind.SUM0 || innerKind == SqlKind.COUNT;
                case MIN -> innerKind == SqlKind.MIN;
                case MAX -> innerKind == SqlKind.MAX;
                default -> false;
            };
        }
    }

    /** The inner aggregate of {@code aggregate} if rule R3 applies, else null. The input of
     * {@code aggregate} is the inner aggregate, or a projection of it. Each key of {@code aggregate} must
     * copy a key of the inner aggregate. A computed key can depend on an inner aggregate value. */
    @Nullable
    static Rollup rollupInput(Aggregate aggregate) {
        RelNode input = aggregate.getInput();
        Project project = null;
        if (input instanceof Project p) {
            project = p;
            input = p.getInput();
        }
        if (!(input instanceof Aggregate inner))
            return null;
        if (aggregate.getGroupType() != Aggregate.Group.SIMPLE || inner.getGroupType() != Aggregate.Group.SIMPLE)
            return null;
        if (aggregate.getGroupSet().isEmpty() || aggregate.getAggCallList().isEmpty())
            return null;
        Rollup rollup = new Rollup(inner, project);
        for (int key: aggregate.getGroupSet()) {
            int field = rollup.innerField(key);
            if (field < 0 || field >= inner.getGroupCount())
                return null;
        }
        return rollup;
    }

    /** The kind of a window function. A function that copies a value of another row, such as LAG,
     * is a transformation. Other window functions are aggregations. */
    static Kind windowCallKind(RexCall call) {
        return switch (call.getKind()) {
            case LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTH_VALUE -> Kind.TRANSFORMATION;
            default -> Kind.AGGREGATION;
        };
    }
}
