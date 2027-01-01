/*
 * Copyright 2022 VMware, Inc.
 * SPDX-License-Identifier: MIT
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.config.CalciteConnectionConfig;
import org.apache.calcite.config.CalciteConnectionConfigImpl;
import org.apache.calcite.config.CalciteConnectionProperty;
import org.apache.calcite.config.Lex;
import org.apache.calcite.config.NullCollation;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.prepare.Prepare;
import org.apache.calcite.rel.CorrelateInvariantChecker;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.RelVisitor;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.externalize.RelWriterImpl;
import org.apache.calcite.rel.hint.HintPredicates;
import org.apache.calcite.rel.hint.HintStrategy;
import org.apache.calcite.rel.hint.HintStrategyTable;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.metadata.ChainedRelMetadataProvider;
import org.apache.calcite.rel.metadata.DefaultRelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMdRowCount;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelDataTypeFieldImpl;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rel.type.RelDataTypeSystemImpl;
import org.apache.calcite.rel.type.RelProtoDataType;
import org.apache.calcite.rel.type.RelRecordType;
import org.apache.calcite.rel.type.StructKind;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.runtime.MapEntry;
import org.apache.calcite.schema.Function;
import org.apache.calcite.schema.Schema;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.lookup.LikePattern;
import org.apache.calcite.schema.lookup.Lookup;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlBasicTypeNameSpec;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCharStringLiteral;
import org.apache.calcite.sql.SqlCollectionTypeNameSpec;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlExplainLevel;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlHint;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlInsert;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlMapTypeNameSpec;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlNumericLiteral;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlOperatorTable;
import org.apache.calcite.sql.SqlOrderBy;
import org.apache.calcite.sql.SqlRowTypeNameSpec;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlSetOption;
import org.apache.calcite.sql.SqlTypeNameSpec;
import org.apache.calcite.sql.SqlUnnestOperator;
import org.apache.calcite.sql.SqlUserDefinedTypeNameSpec;
import org.apache.calcite.sql.SqlUtil;
import org.apache.calcite.sql.SqlWithItem;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.dialect.OracleSqlDialect;
import org.apache.calcite.sql.fun.SqlDatetimeSubtractionOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.pretty.SqlPrettyWriter;
import org.apache.calcite.sql.type.ArraySqlType;
import org.apache.calcite.sql.type.BasicSqlType;
import org.apache.calcite.sql.type.IntervalSqlType;
import org.apache.calcite.sql.type.MapSqlType;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeMappingRule;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.sql.util.SqlOperatorTables;
import org.apache.calcite.sql.util.SqlShuttle;
import org.apache.calcite.sql.validate.SqlConformance;
import org.apache.calcite.sql.validate.SqlConformanceEnum;
import org.apache.calcite.sql.validate.SqlDelegatingConformance;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.sql.validate.implicit.TypeCoercionImpl;
import org.apache.calcite.sql2rel.ConvertToChecked;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.Litmus;
import org.apache.calcite.util.Pair;
import org.dbsp.generated.parser.DbspParserImpl;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.Documentation;
import org.dbsp.sqlCompiler.compiler.IErrorReporter;
import org.dbsp.sqlCompiler.compiler.ProgramMetadata;
import org.dbsp.sqlCompiler.compiler.errors.CompilationError;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.errors.SourceFileContents;
import org.dbsp.sqlCompiler.compiler.errors.SourcePosition;
import org.dbsp.sqlCompiler.compiler.errors.SourcePositionRange;
import org.dbsp.sqlCompiler.compiler.errors.UnimplementedException;
import org.dbsp.sqlCompiler.compiler.errors.UnsupportedException;
import org.dbsp.sqlCompiler.compiler.frontend.TypeCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.CalciteToDBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.ExtendedSqlParserPos;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CalciteFunctions;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CaseInsensitiveOperatorTable;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.ExternalFunction;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.SqlArrayAggFunction;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.SqlLowercaseUnnestOperator;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.SqlSafeCastFunction;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.SqlUserDefinedAggregationFunction;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.optimizer.CalciteOptimizer;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.optimizer.FelderaRexExecutor;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.frontend.parser.PropertyList;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlAttributeDefinition;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlCreateAggregate;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlCreateFunctionDeclaration;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlCreateIndex;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlCreateTable;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlCreateType;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlCreateView;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlDeclareView;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlDropTable;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlExtendedColumnDeclaration;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlForeignKey;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlFragment;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlFragmentCharacterString;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlFragmentIdentifier;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlLateness;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlPrimaryKey;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlRemove;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlViewColumnDeclaration;
import org.dbsp.sqlCompiler.compiler.frontend.statements.CreateAggregateStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.CreateFunctionStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.CreateIndexStatement;
import org.dbsp.sqlCompiler.compiler.frontend.connectors.ConnectorValidator;
import org.dbsp.sqlCompiler.compiler.frontend.statements.CreateTableStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.CreateTypeStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.CreateViewStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.DeclareViewStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.DropTableStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.RelStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.SetOptionStatement;
import org.dbsp.sqlCompiler.compiler.frontend.statements.TableModifyStatement;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDecimal;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTime;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTimestamp;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTimestampTz;
import org.dbsp.util.ICastable;
import org.dbsp.util.IWritesLogs;
import org.dbsp.util.Linq;
import org.dbsp.util.Logger;
import org.dbsp.util.Properties;
import org.dbsp.util.Result;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static org.apache.calcite.util.Static.RESOURCE;

/**
 * The SqlToRel compiler compiles SQL into Calcite RelNode representations.
 * It is stateful.
 * A sequence of statements is supplied as SQL strings:
 * - table definition statements
 * - insert or remove statements
 * - type creation statements
 * - function creation statements
 * - view definition statements
 * - lateness statements
 * For each statement the compiler returns a RelStatement,
 * a representation roughly at the Rel level.
 * The front-end offers several APIs, invoked in this order:
 * - parse SQL (using {@link SqlToRelCompiler#parse})
 * - compile SqlNode to RelNode (using {@link SqlToRelCompiler#compile})
 * - optimize RelNode (using {@link SqlToRelCompiler#optimize(RelNode, boolean, RelBuilder)})
 *   Optimize is called automatically from compile().
 */
public class SqlToRelCompiler implements IWritesLogs {
    private final CompilerOptions options;
    private final SqlParser.Config parserConfig;
    private final Catalog calciteCatalog;
    public final RelOptCluster cluster;
    private final SqlToRelConverter.Config converterConfig;
    /** Perform additional type validation in top of the Calcite rules. */
    @Nullable
    private SqlValidator validator;
    @Nullable
    private FelderaSqlToRelConverter converter;
    private final ExtraValidation extraValidator;
    private final CalciteConnectionConfig connectionConfig;
    private final IErrorReporter errorReporter;
    /** Receives the optimizer of each view before it runs and may insert steps into it.
     * Testing hook, for observing intermediate plans: production code must leave it null. */
    @Nullable
    public Consumer<CalciteOptimizer> optimizerHook = null;
    private final SchemaPlus rootSchema;
    private final CustomFunctions customFunctions;
    /** User-defined types */
    private final HashMap<ProgramIdentifier, RelDataType> udt;
    /** Literals validated as column default values.  Key is the SQL text of the literal,
     * value is the validated expression. */
    private final HashMap<String, RexNode> validatedLiterals;
    private final HashMap<ProgramIdentifier, DeclareViewStatement> declaredViews;
    /** Names of the relations in the SQL that the compiler synthesizes to validate an
     * expression.  The clone that compiles that SQL shares the program's catalog and view
     * declarations, so these names carry the FELDERA_ prefix of the other compiler-defined
     * relations, such as FELDERA_ERROR_TABLE. */
    static final String SYNTHESIZED_TABLE = "FELDERA_SYNTHESIZED_TABLE";
    static final String SYNTHESIZED_VIEW = "FELDERA_SYNTHESIZED_VIEW";
    /** Recursive views which have been referred */
    private final Set<ProgramIdentifier> usedViewDeclarations;
    private final RelBuilder relBuilder;

    /** Views which have been defined */
    private final Set<ProgramIdentifier> definedViews;
    /** Records which user-defined functions, aggregates, and types the program uses.
     * Shared among sub-compilers that are used to compile generated SQL.
     * Unused declarations are reported at the end of compilation. */
    private final UsedDeclarations usedDeclarations;
    /** True if a view can have two columns with the same name */
    private boolean allowDuplicateColumns = true;
    // Changing this may break all sorts of things.  Calcite is very brittle to this kind of stuff.
    public static final Casing UNQUOTED_CASING = Casing.TO_LOWER;
    // Other databases that have this null collation:
    // Spark, SQL Server, MySQL, SQLite
    public static final NullCollation NULL_COLLATION = NullCollation.LOW;

    public static final Map<String, SqlTypeName> DEFAULT_TYPE_ALIASES = new HashMap<>();

    static {
        DEFAULT_TYPE_ALIASES.put("BYTEA", SqlTypeName.VARBINARY);
        DEFAULT_TYPE_ALIASES.put("DATETIME", SqlTypeName.TIMESTAMP);
        DEFAULT_TYPE_ALIASES.put("INT2", SqlTypeName.SMALLINT);
        DEFAULT_TYPE_ALIASES.put("INT8", SqlTypeName.BIGINT);
        DEFAULT_TYPE_ALIASES.put("INT4", SqlTypeName.INTEGER);
        DEFAULT_TYPE_ALIASES.put("SIGNED", SqlTypeName.INTEGER);
        DEFAULT_TYPE_ALIASES.put("INT64", SqlTypeName.BIGINT);
        DEFAULT_TYPE_ALIASES.put("FLOAT64", SqlTypeName.DOUBLE);
        DEFAULT_TYPE_ALIASES.put("FLOAT32", SqlTypeName.REAL);
        DEFAULT_TYPE_ALIASES.put("FLOAT4", SqlTypeName.REAL);
        DEFAULT_TYPE_ALIASES.put("FLOAT8", SqlTypeName.DOUBLE);
        DEFAULT_TYPE_ALIASES.put("STRING", SqlTypeName.VARCHAR);
        DEFAULT_TYPE_ALIASES.put("NUMBER", SqlTypeName.DECIMAL);
        DEFAULT_TYPE_ALIASES.put("TEXT", SqlTypeName.VARCHAR);
        DEFAULT_TYPE_ALIASES.put("BOOL", SqlTypeName.BOOLEAN);
    }

    // Three Join hints.  In the SqlNode stage these hints hold a tableName argument,
    // in the RelNode stage they hold a list with 2 elements (inputNo, tableName).
    public static final String HINT_BROADCAST = "broadcast";
    public static final String HINT_BALANCE = "balance";
    public static final String HINT_SHARD = "shard";
    // Hint holding the name of an aliased sub-relation; inserted by FelderaSqlToRelConverter,
    // and removed before the optimizer runs.
    public static final String HINT_ALIAS = "alias";

    static final Set<String> JOIN_HINTS = new HashSet<>() {{
        add(HINT_BALANCE);
        add(HINT_BROADCAST);
        add(HINT_SHARD);
    }};

    /** Names of the hints that the HintStrategyTable registers */
    static final Set<String> KNOWN_HINTS = new HashSet<>() {{
        addAll(JOIN_HINTS);
        add(HINT_ALIAS);
    }};

    /** Name of the warning; silenced by {@code SET FELDERA_IGNORE_WARNING_UNKNOWN_HINT = ON} */
    public static final String UNKNOWN_HINT = "Unknown hint";
    /** Name of the warning; silenced by {@code SET FELDERA_IGNORE_WARNING_NULL_INDEX = ON} */
    public static final String NULL_INDEX = "NULL index";

    public static boolean isJoinHint(RelHint hint) {
        return JOIN_HINTS.contains(hint.hintName);
    }

    boolean checkHintHasArgument(RelHint hint, Litmus unused) {
        if (hint.listOptions.isEmpty()) {
            this.errorReporter.reportError(new SourcePositionRange(hint.pos),
                    "Invalid hint",
                    "Hint " + Utilities.singleQuote(hint.hintName) + " requires a list of arguments");
            return false;
        }
        return true;
    }

    public SqlToRelCompiler(CompilerOptions options, IErrorReporter errorReporter) {
        this.options = options;
        this.errorReporter = errorReporter;
        this.customFunctions = new CustomFunctions();
        this.definedViews = new HashSet<>();
        this.extraValidator = new ExtraValidation(errorReporter);

        java.util.Properties connConfigProp = new java.util.Properties();
        // This influences function name lookup.
        // We want that to be case-insensitive.
        // Notice that this does NOT affect the parser, only the validator.
        connConfigProp.put(CalciteConnectionProperty.CASE_SENSITIVE.camelName(), String.valueOf(true));
        connConfigProp.put(CalciteConnectionProperty.DEFAULT_NULL_COLLATION.camelName(), NULL_COLLATION);
        this.udt = new HashMap<>();
        this.validatedLiterals = new HashMap<>();
        this.connectionConfig = new CalciteConnectionConfigImpl(connConfigProp);
        this.parserConfig = SqlParser.config()
                .withLex(Lex.ORACLE)
                // Our own parser factory
                .withParserFactory(DbspParserImpl.FACTORY)
                .withUnquotedCasing(UNQUOTED_CASING)
                .withQuotedCasing(Casing.UNCHANGED)
                .withConformance(SqlConformanceEnum.LENIENT);
        this.calciteCatalog = new Catalog("schema");
        this.rootSchema = CalciteSchema.createRootSchema(false, false).plus();
        this.rootSchema.add(calciteCatalog.schemaName, this.calciteCatalog);
        // Register standard types
        for (var entry: DEFAULT_TYPE_ALIASES.entrySet())
            this.rootSchema.add(entry.getKey(), factory -> factory.createSqlType(entry.getValue()));

        // This planner does not do anything.
        // We use a series of planner stages later to perform the real optimizations.
        RelOptPlanner planner = new HepPlanner(new HepProgramBuilder().build());
        planner.setExecutor(FelderaRexExecutor.INSTANCE);
        HintStrategyTable.Builder hintsBuilder = HintStrategyTable.builder();
        for (String hint : JOIN_HINTS)
            hintsBuilder.hintStrategy(hint, HintStrategy.builder(HintPredicates.JOIN)
                    .optionChecker(this::checkHintHasArgument)
                    .build());
        // Alias is an internal hint used by the compiler, not exposed to users
        // It is really an annotation attached to a rel node remembering the original AS alias
        hintsBuilder.hintStrategy(HINT_ALIAS, HintStrategy.builder(HintPredicates.JOIN).build());
        HintStrategyTable hints = hintsBuilder.build();
        this.cluster = RelOptCluster.create(planner, new FelderaRexBuilder(this.typeFactory));
        this.cluster.setHintStrategies(hints);
        var metadataProvider = ChainedRelMetadataProvider.of(List.of(RelMdRowCount.SOURCE,
                DefaultRelMetadataProvider.INSTANCE));
        this.cluster.setMetadataProvider(metadataProvider);
        this.converterConfig = SqlToRelConverter.config()
                .withExpand(false)
                // IN lists stay predicates instead of joins with VALUES
                .withInSubQueryThreshold(Integer.MAX_VALUE)
                .withTrimUnusedFields(true)
                .withRelBuilderConfigTransform(t -> t.withSimplify(false))
                .withHintStrategyTable(hints)
                ;
        this.validator = null;
        this.converter = null;
        this.usedViewDeclarations = new HashSet<>();
        this.usedDeclarations = new UsedDeclarations();
        this.declaredViews = new HashMap<>();
        this.relBuilder = this.converterConfig.getRelBuilderFactory()
                .create(this.cluster, null)
                .transform(this.converterConfig.getRelBuilderConfigTransform());

        SqlOperatorTable operatorTable = this.createOperatorTable();
        this.addOperatorTable(operatorTable);
    }

    /** Create a copy of the 'source' compiler which can be used to compile
     * some generated SQL without affecting its data structures,
     * except {@link #usedDeclarations} */
    public SqlToRelCompiler(SqlToRelCompiler source) {
        this(source, source.errorReporter);
    }

    /** A copy of 'source' which reports problems to 'errorReporter' */
    public SqlToRelCompiler(SqlToRelCompiler source, IErrorReporter errorReporter) {
        this.options = source.options;
        this.parserConfig = source.parserConfig;
        this.cluster = source.cluster;
        this.converterConfig = source.converterConfig;
        this.connectionConfig = source.connectionConfig;
        this.errorReporter = errorReporter;
        this.customFunctions = new CustomFunctions(source.customFunctions);
        this.calciteCatalog = new Catalog(source.calciteCatalog);
        this.udt = new HashMap<>(source.udt);
        this.validatedLiterals = new HashMap<>();
        this.declaredViews = new HashMap<>(source.declaredViews);
        this.rootSchema = CalciteSchema.createRootSchema(false, false).plus();
        this.copySchema(source.rootSchema);
        this.rootSchema.add(this.calciteCatalog.schemaName, this.calciteCatalog);
        this.usedViewDeclarations = new HashSet<>(source.usedViewDeclarations);
        this.usedDeclarations = source.usedDeclarations;
        this.allowDuplicateColumns = source.allowDuplicateColumns;
        this.definedViews = new HashSet<>(source.definedViews);
        this.extraValidator = source.extraValidator;
        this.relBuilder = source.relBuilder;
        this.addOperatorTable(Objects.requireNonNull(source.validator).getOperatorTable());
    }

    void copySchema(SchemaPlus source) {
        Lookup<Table> tables = source.tables();
        for (String name: tables.getNames(LikePattern.any()))
            this.rootSchema.add(name, Objects.requireNonNull(tables.get(name)));
        for (String name: source.getTypeNames())
            this.rootSchema.add(name, Objects.requireNonNull(source.getType(name)));
        for (String name: source.getFunctionNames())
            for (Function function: source.getFunctions(name))
                this.rootSchema.add(name, function);
        Lookup<? extends SchemaPlus> subSchemas = source.subSchemas();
        for (String name: source.subSchemas().getNames(LikePattern.any()))
            this.rootSchema.add(name, Objects.requireNonNull(subSchemas.get(name)));
    }

    public void setAllowDuplicateColumns(boolean allow) {
        this.allowDuplicateColumns = allow;
    }

    public CustomFunctions getCustomFunctions() {
        return this.customFunctions;
    }

    public static final RelDataTypeSystem TYPE_SYSTEM = new RelDataTypeSystemImpl() {
        @Override
        public int getMaxPrecision(SqlTypeName typeName) {
            if (typeName == SqlTypeName.DECIMAL)
                return DBSPTypeDecimal.MAX_PRECISION;
            else if (typeName == SqlTypeName.TIME)
                return DBSPTypeTime.PRECISION;
            else if (typeName == SqlTypeName.TIMESTAMP)
                return DBSPTypeTimestamp.PRECISION;
            else if (typeName == SqlTypeName.TIMESTAMP_TZ)
                return DBSPTypeTimestampTz.PRECISION;
            else return super.getMaxPrecision(typeName);
        }

        @Override
        public int getDefaultPrecision(SqlTypeName typeName) {
            if (typeName == SqlTypeName.TIMESTAMP)
                return DBSPTypeTimestamp.PRECISION;
            else if (typeName == SqlTypeName.TIMESTAMP_TZ)
                return DBSPTypeTimestampTz.PRECISION;
            else if (typeName == SqlTypeName.TIME)
                return DBSPTypeTime.PRECISION;
            return super.getDefaultPrecision(typeName);
        }

        @Override
        public int getMaxScale(SqlTypeName typeName) {
            if (typeName == SqlTypeName.DECIMAL)
                return DBSPTypeDecimal.MAX_SCALE;
            return super.getMaxScale(typeName);
        }

        @Override
        public boolean shouldConvertRaggedUnionTypesToVarying() { return true; }
    };

    public void emptyStatement() {
        this.newlines.append("\n");
    }

    /** A TypeFactory which has a custom id, which is used to generate some unique type names */
    public static class CustomTypeFactory extends SqlTypeFactoryImpl {
        /** Number of digits of the largest BIGINT UNSIGNED value */
        static final int UBIGINT_DIGITS = 20;
        static int currentId = 0;
        public final int id;

        CustomTypeFactory() {
            super(TYPE_SYSTEM);
            this.id = currentId++;
        }

        @Override
        public Charset getDefaultCharset() {
            return StandardCharsets.UTF_8;
        }

        @Override
        public RelDataType createStructType(
                final List<RelDataType> typeList,
                final List<String> fieldNameList) {
            return super.createStructType(StructKind.PEEK_FIELDS_NO_EXPAND, typeList, fieldNameList);
        }

        @Override
        public RelDataType createStructType(
                final List<? extends Map.Entry<String, RelDataType>> fieldList) {
            return this.createStructType(Pair.right(fieldList), Pair.left(fieldList));
        }

        @Override
        @SuppressWarnings("deprecation")
        public FieldInfoBuilder builder() {
            return new FieldInfoBuilder(this).kind(StructKind.PEEK_FIELDS_NO_EXPAND);
        }

        // TODO: fix in Calcite, which gives BIGINT UNSIGNED 19 digits, then remove this method
        // and CustomTypeCoercion; see https://github.com/feldera/feldera/issues/8700
        @Override
        @Nullable
        public RelDataType leastRestrictive(List<RelDataType> types, SqlTypeMappingRule mappingRule) {
            if (Linq.any(types, t -> t.getSqlTypeName() == SqlTypeName.DECIMAL)) {
                RelDataType decimal = this.createSqlType(SqlTypeName.DECIMAL, UBIGINT_DIGITS, 0);
                types = Linq.map(types, t -> t.getSqlTypeName() == SqlTypeName.UBIGINT ?
                        this.createTypeWithNullability(decimal, t.isNullable()) : t);
            }
            return super.leastRestrictive(types, mappingRule);
        }

        @Override
        public RelDataType enforceTypeWithNullability(RelDataType type, boolean nullable) {
            if (type.isNullable() == nullable)
                return type;
            RelDataType newType;
            if (type instanceof BasicSqlType) {
                newType = ((BasicSqlType)type).createWithNullability(nullable);
            } else if (type instanceof MapSqlType) {
                newType = new MapSqlType(Objects.requireNonNull(type.getKeyType()),
                        Objects.requireNonNull(type.getValueType()), nullable);
            } else if (type instanceof ArraySqlType) {
                newType = new ArraySqlType(Objects.requireNonNull(type.getComponentType()), nullable);
            } else if (type instanceof IntervalSqlType) {
                newType = new IntervalSqlType(this.typeSystem,
                        Objects.requireNonNull(type.getIntervalQualifier(), () -> "type.getIntervalQualifier() for " + type),
                        nullable);
            } else if (type instanceof RelRecordType) {
                return this.canonize(type.getStructKind(), type.getFieldNames(), new AbstractList<>() {
                    public RelDataType get(int index) {
                        return (type.getFieldList().get(index)).getType();
                    }
                    public int size() {
                        return type.getFieldCount();
                    }
                }, nullable);
            } else {
                throw new UnimplementedException("Unsupported SQL type ", CalciteObject.create(type));
            }

            return this.canonize(newType);
        }
    }

    /** Chooses the types to which implicit casts convert */
    static class CustomTypeCoercion extends TypeCoercionImpl {
        CustomTypeCoercion(RelDataTypeFactory typeFactory, SqlValidator validator) {
            super(typeFactory, validator);
        }

        /** The type to which an argument is converted if a function expects a type of the family 'expected' */
        @Override
        @Nullable
        public RelDataType implicitCast(RelDataType in, SqlTypeFamily expected) {
            // Calcite's INTEGER family has only the signed types
            if (expected == SqlTypeFamily.INTEGER && SqlTypeName.UNSIGNED_TYPES.contains(in.getSqlTypeName()))
                return this.factory.createSqlType(SqlTypeName.BIGINT);
            return super.implicitCast(in, expected);
        }

        /** If 'type' is an unsigned integer and 'other' is a signed integer, returns the smallest signed type
         * that holds all the values of 'type'; otherwise returns 'type'. */
        @Nullable
        private RelDataType toSigned(@Nullable RelDataType type, @Nullable RelDataType other) {
            if (type == null || other == null || !SqlTypeName.INT_TYPES.contains(other.getSqlTypeName()))
                return type;
            RelDataType result = switch (type.getSqlTypeName()) {
                case UTINYINT -> this.factory.createSqlType(SqlTypeName.SMALLINT);
                case USMALLINT -> this.factory.createSqlType(SqlTypeName.INTEGER);
                case UINTEGER -> this.factory.createSqlType(SqlTypeName.BIGINT);
                case UBIGINT -> this.factory.createSqlType(SqlTypeName.DECIMAL, CustomTypeFactory.UBIGINT_DIGITS, 0);
                default -> type;
            };
            return this.factory.createTypeWithNullability(result, type.isNullable());
        }

        /** The type in which the comparison of two values is computed */
        @Override
        @Nullable
        public RelDataType commonTypeForBinaryComparison(@Nullable RelDataType left, @Nullable RelDataType right) {
            RelDataType result = super.commonTypeForBinaryComparison(
                    this.toSigned(left, right), this.toSigned(right, left));
            return result == null ? null : this.keepScale(result, left, right);
        }

        /** The type 'common' of 'left' and 'right', without rounding.
         * If no DECIMAL type has enough digits for both values, Calcite lowers the scale, which rounds the values.
         * Keep the larger scale, like Spark and DuckDB; the cast fails at runtime for a value that has too
         * many digits before the decimal point. */
        private RelDataType keepScale(RelDataType common, RelDataType left, RelDataType right) {
            if (left.equals(right))
                return common;
            SqlTypeName name = common.getSqlTypeName();
            RelDataType result;
            if (name == SqlTypeName.DECIMAL && SqlTypeUtil.isExactNumeric(left) && SqlTypeUtil.isExactNumeric(right)) {
                int integerDigits = common.getPrecision() - common.getScale();
                if (Linq.any(List.of(left, right), t -> t.getSqlTypeName() == SqlTypeName.UBIGINT))
                    integerDigits = Math.max(CustomTypeFactory.UBIGINT_DIGITS, integerDigits);
                int scale = Math.max(left.getScale(), right.getScale());
                // createSqlType limits the precision to the maximum
                result = this.factory.createSqlType(SqlTypeName.DECIMAL, integerDigits + scale, scale);
            } else if (left.getSqlTypeName() != name || right.getSqlTypeName() != name) {
                return common;
            } else if (name == SqlTypeName.ARRAY) {
                result = this.factory.createArrayType(this.keepScale(
                        common.getComponentType(), left.getComponentType(), right.getComponentType()), -1);
            } else if (name == SqlTypeName.MAP) {
                result = this.factory.createMapType(
                        this.keepScale(common.getKeyType(), left.getKeyType(), right.getKeyType()),
                        this.keepScale(common.getValueType(), left.getValueType(), right.getValueType()));
            } else if (name == SqlTypeName.ROW) {
                List<RelDataType> fields = new ArrayList<>();
                for (int i = 0; i < common.getFieldCount(); i++)
                    fields.add(this.keepScale(common.getFieldList().get(i).getType(),
                            left.getFieldList().get(i).getType(), right.getFieldList().get(i).getType()));
                result = this.factory.createStructType(common.getStructKind(), fields, common.getFieldNames());
            } else {
                return common;
            }
            return this.factory.createTypeWithNullability(result, common.isNullable());
        }
    }

    // A new typeFactory will be created for each program compiled.
    // Useful when compiling together many tests.
    public final CustomTypeFactory typeFactory = new CustomTypeFactory();

    /** Invoked when front-end compilation is finished, to do additional validation */
    public void endCompilation(IErrorReporter reporter) {
        for (var declared: this.declaredViews.keySet()) {
            if (this.definedViews.contains(declared))
                continue;
            DeclareViewStatement dv = this.declaredViews.get(declared);
            if (this.usedViewDeclarations.contains(declared))
                reporter.reportError(dv.getPosition(), "View not defined",
                        "Recursive view " + declared.singleQuote() + " is declared but not defined");
            else
                reporter.reportWarning(dv.getPosition(), "Unused view declaration",
                        "Declared recursive view " + declared.singleQuote() + " not used");
        }
        this.usedDeclarations.report(reporter);
    }

    /** Additional validation tests on top of Calcite.
     * We need to do these before conversion to Rel, because Rel
     * does not have source position information anymore. */
    public class ExtraValidation extends SqlBasicVisitor<Void> {
        final IErrorReporter errorReporter;

        public ExtraValidation(IErrorReporter errorReporter) {
            this.errorReporter = errorReporter;
        }

        /** Calcite has no quantified IS [NOT] DISTINCT FROM: in 'x <=> SOME (query)' the parser
         * applies the SOME aggregate function, or an unknown function ALL, to the query */
        void checkQuantifiedDistinct(SqlCall call) {
            if (!(call.operand(1) instanceof SqlCall right) || right.operandCount() != 1)
                return;
            String name = right.getOperator().getName();
            String quantifier;
            if (name.equalsIgnoreCase("SOME"))
                quantifier = "SOME";
            else if (name.equalsIgnoreCase("ALL"))
                quantifier = "ALL";
            else
                return;
            SqlNode argument = right.operand(0);
            if (argument == null || !SqlKind.QUERY.contains(argument.getKind()))
                return;
            String rewrite = quantifier.equals("ALL") ? "NOT EXISTS" : "EXISTS";
            this.errorReporter.reportError(new SourcePositionRange(call.getParserPosition()),
                    UnsupportedException.KIND,
                    Utilities.singleQuote(call.getOperator().getName()) + " cannot be combined with " +
                            Utilities.singleQuote(quantifier) + "; consider using " +
                            Utilities.singleQuote(rewrite) + " instead.\n" +
                            QUANTIFIED_DISTINCT_DOCUMENTATION.citation());
        }

        /** Calcite can build calls that have null operands.
         * Find such cases and reject them. */
        @Override
        public Void visit(SqlCall call) {
            SourcePositionRange position = new SourcePositionRange(call.getParserPosition());
            if (call instanceof SqlWithItem item && item.recursive.booleanValue()) {
                this.errorReporter.reportError(
                        new SourcePositionRange(item.name.getParserPosition()),
                        "Not supported",
                        "RECURSIVE queries in WITH are not supported; " +
                                "use DECLARE RECURSIVE VIEW instead. " +
                                RECURSION_DOCUMENTATION.citation());
            }
            if (call.getKind() == SqlKind.IS_NOT_DISTINCT_FROM || call.getKind() == SqlKind.IS_DISTINCT_FROM)
                this.checkQuantifiedDistinct(call);
            SqlOperator operator = call.getOperator();
            if (operator instanceof SqlFunction) {
                for (SqlNode node : call.getOperandList()) {
                    if (node == null)
                        this.errorReporter.reportError(position,
                                "Illegal expression",
                                "Expression is missing some required operands");
                }
            }
            if (operator instanceof SqlDatetimeSubtractionOperator) {
                Utilities.enforce(call.operandCount() == 3);
                SqlNode interval = call.getOperandList().get(2);
                Utilities.enforce(interval instanceof SqlIntervalQualifier);
                SqlIntervalQualifier qual = (SqlIntervalQualifier) interval;
                switch (qual.timeUnitRange) {
                    case QUARTER:
                    case WEEK:
                    case MILLISECOND:
                    case MICROSECOND:
                    case NANOSECOND:
                    case DOW:
                    case ISODOW:
                    case DOY:
                    case EPOCH:
                    case DECADE:
                    case CENTURY:
                    case MILLENNIUM:
                        this.errorReporter.reportError(position, "Unsupported interval",
                                "Interval type " + Utilities.singleQuote(qual.timeUnitRange.toString()) +
                                        " not supported for difference operator");
                        break;
                    case YEAR:
                    case YEAR_TO_MONTH:
                    case DAY_TO_HOUR:
                    case DAY_TO_MINUTE:
                    case DAY_TO_SECOND:
                    case HOUR:
                    case HOUR_TO_MINUTE:
                    case HOUR_TO_SECOND:
                    case MINUTE:
                    case MINUTE_TO_SECOND:
                    case ISOYEAR:
                    case MONTH:
                    case DAY:
                    case SECOND:
                        break;
                }
            }
            return super.visit(call);
        }

        @Override
        public Void visit(SqlDataTypeSpec type) {
            SqlTypeNameSpec typeNameSpec = type.getTypeNameSpec();
            if (typeNameSpec instanceof SqlBasicTypeNameSpec basic) {
                // I don't know how to get the SqlTypeName otherwise
                RelDataType relDataType = SqlToRelCompiler.this.specToRel(type, false);
                if (relDataType.getSqlTypeName() == SqlTypeName.DECIMAL) {
                    if (basic.getPrecision() < basic.getScale()) {
                        SourcePositionRange position = new SourcePositionRange(typeNameSpec.getParserPos());
                        this.errorReporter.reportError(position,
                                "Illegal type", "DECIMAL type must have scale <= precision");
                    }
                    if (basic.getPrecision() > DBSPTypeDecimal.MAX_PRECISION) {
                        SourcePositionRange position = new SourcePositionRange(typeNameSpec.getParserPos());
                        this.errorReporter.reportError(position,
                                "Illegal type",
                                "Maximum precision supported for DECIMAL is " + DBSPTypeDecimal.MAX_PRECISION);
                    }
                    if (basic.getScale() == RelDataType.SCALE_NOT_SPECIFIED &&
                            basic.getPrecision() == RelDataType.PRECISION_NOT_SPECIFIED) {
                        SourcePositionRange position = new SourcePositionRange(typeNameSpec.getParserPos());
                        this.errorReporter.reportWarning(position, "DECIMAL precision and scale unspecified",
                                "DECIMAL/NUMERIC type used without specifying precision and scale.\n" +
                                        "This is interpreted as DECIMAL(" + DBSPTypeDecimal.MAX_PRECISION + ", 0)");
                    }
                } else if (relDataType.getSqlTypeName() == SqlTypeName.FLOAT) {
                    SourcePositionRange position = new SourcePositionRange(typeNameSpec.getParserPos());
                    this.errorReporter.reportError(position,
                            "Illegal type", "Do not use the FLOAT type, please use REAL or DOUBLE");
                }
            }
            return super.visit(type);
        }
    }

    SqlOperatorTable createOperatorTable() {
        return SqlOperatorTables.chain(
                CalciteFunctions.INSTANCE.getFunctions(),
                new CaseInsensitiveOperatorTable(this.customFunctions.getInitialFunctions())
        );
    }

    public void addSchemaSource(String name, Schema schema) {
        this.rootSchema.add(name, schema);
    }

    static class Conformance extends SqlDelegatingConformance {
        protected Conformance(SqlConformance delegate) {
            super(delegate);
        }

        @Override
        public boolean isGroupByOrdinal() {
            return true;
        }

        @Override
        public SqlConformance.SelectAliasLookup isSelectAlias() {
            return SelectAliasLookup.LEFT_TO_RIGHT;
        }

        @Override
        public boolean isGroupByAlias() {
            return true;
        }

        @Override
        public boolean isHavingAlias() {
            return true;
        }

        @Override
        public boolean allowLambdaClosure() {
            return true;
        }

        @Override
        public boolean isDistinctOnAllowed() {
            return true;
        }
    }

    /** Add a new set of operators to the operator table.  Creates a new validator, converter */
    public void addOperatorTable(SqlOperatorTable operatorTable) {
        SqlOperatorTable newOperatorTable;
        if (this.validator != null) {
            newOperatorTable = SqlOperatorTables.chain(
                    this.validator.getOperatorTable(),
                    operatorTable);
        } else {
            newOperatorTable = operatorTable;
        }
        SqlValidator.Config validatorConfig = SqlValidator.Config.DEFAULT
                .withIdentifierExpansion(true)
                .withDefaultNullCollation(NULL_COLLATION)
                .withCallRewrite(false)
                .withTypeCoercionFactory(CustomTypeCoercion::new)
                ;
        validatorConfig = validatorConfig.withConformance(new Conformance(validatorConfig.conformance()));
        Prepare.CatalogReader catalogReader = new CalciteCatalogReader(
                CalciteSchema.from(this.rootSchema),
                Collections.singletonList(calciteCatalog.schemaName),
                this.typeFactory,
                this.connectionConfig);
        this.validator = new FelderaSqlValidator(
                newOperatorTable,
                catalogReader,
                this.typeFactory,
                validatorConfig,
                // The lambda reads the remap when the validator reports an error:
                // a clone of this compiler replaces the remap after it creates its validator
                position -> this.sourcePositionRemap.apply(position),
                () -> this.allowDuplicateColumns
        );
        this.converter = new FelderaSqlToRelConverter(
                (type, query, schema, path) -> null,
                this.validator,
                catalogReader,
                this.cluster,
                ConvertletTable.INSTANCE,
                this.converterConfig
        );
    }

    public boolean functionExists(String identifier) {
        List<SqlOperator> operators = Objects.requireNonNull(this.validator).getOperatorTable().getOperatorList();
        for (SqlOperator op: operators) {
            if (op instanceof SqlAggFunction)
                // These names are not ambiguous
                continue;
            if (op.kind == SqlKind.ITEM ||
                    op.kind == SqlKind.DOT ||
                    op.kind == SqlKind.SEARCH)
                // These are actually not named
                continue;
            if (op.getName().equalsIgnoreCase(identifier)) {
                return true;
            }
        }
        return false;
    }

    /** aka EXPLAIN */
    public static String getPlan(RelNode rel) {
        return toString(rel, SqlExplainLevel.ALL_ATTRIBUTES, true);
    }

    public RexBuilder getRexBuilder() {
        return this.cluster.getRexBuilder();
    }

    /** Keep here a number of empty lines.  This is done to fool the SqlParser
     * below: for each invocation of parseStatements we create a new SqlParser.
     * There is no way to reuse the previous parser one, unfortunately. */
    public static final Documentation.Link RECURSION_DOCUMENTATION = new Documentation.Link("sql/recursion");
    public static final Documentation.Link QUANTIFIED_DISTINCT_DOCUMENTATION =
            new Documentation.Link("sql/comparisons", "any");
    final StringBuilder newlines = new StringBuilder();
    /** Maps a position in the program being compiled to the position reported to the user.
     * This is the identity function, except while compiling SQL that the compiler generates:
     * the body of a user-defined function, a column default value, or a lateness. */
    UnaryOperator<SqlParserPos> sourcePositionRemap = UnaryOperator.identity();

    /** Create a new parser.
     * @param sql       Program to parse.
     * @param saveLines If true remember the number of lines used by the program. */
    SqlParser createSqlParser(String sql, boolean saveLines) {
        // This function can be invoked multiple times.
        // In order to get correct line numbers, we feed the parser extra empty lines
        // before the statements we compile in this round.
        String toParse = this.newlines + sql;
        SqlParser sqlParser = SqlParser.create(toParse, this.parserConfig);
        if (saveLines) {
            int lines = sql.split("\n").length;
            this.newlines.append("\n".repeat(lines));
        }
        return sqlParser;
    }

    ExtraValidation getExtraValidator() {
        return Objects.requireNonNull(this.extraValidator);
    }

    SqlValidator getValidator() {
        return Objects.requireNonNull(this.validator);
    }

    public SqlToRelConverter getConverter() {
        return Objects.requireNonNull(this.converter);
    }

    /** Given a SQL statement returns a SqlNode - a calcite AST
     * representation of the query.
     * @param sql  SQL query to compile
     * @param saveLines  True if the lines "take space": are accounted as part of the input program
     * @param postprocess  If false, skip {@link #postParsingProcess(ParsedStatement)} */
    public SqlNode parse(String sql, boolean saveLines, boolean postprocess) throws SqlParseException {
        SqlParser sqlParser = this.createSqlParser(sql, saveLines);
        SqlNode result = sqlParser.parseStmt();
        return postprocess ? this.postParsingProcess(result, saveLines) : result;
    }

    /** Remove calls to unary plus */
    static class RemoveUnaryNoop extends SqlShuttle {
        @Override
        public @org.checkerframework.checker.nullness.qual.Nullable SqlNode visit(SqlCall call) {
            SqlCall newCall = Objects.requireNonNull((SqlCall) super.visit(call));
            if (newCall.getOperator().kind == SqlKind.PLUS_PREFIX) {
                Utilities.enforce(newCall.getOperandList().size() == 1,
                        () -> "Expected unary plus to have exactly 1 operand");
                return newCall.getOperandList().get(0);
            }
            return newCall;
        }
    }

    static class ReplacePositions extends SqlShuttle {
        final boolean internal;

        ReplacePositions(boolean internal) {
            this.internal = internal;
        }

        @Override
        public @org.checkerframework.checker.nullness.qual.Nullable SqlNode visit(SqlCall call) {
            SqlCall newCall = Objects.requireNonNull((SqlCall) super.visit(call));
            SqlParserPos pos = new ExtendedSqlParserPos(call.getParserPosition(), this.internal);
            newCall = (SqlCall) newCall.clone(pos);
            return newCall;
        }
    }

    /** Replace calls to SqlCastIOperator which are SAFE_CASTS with calls to SqlSafeCastOperator */
    static class ReplaceSafeCasts extends SqlShuttle {
        @Override
        public @org.checkerframework.checker.nullness.qual.Nullable SqlNode visit(SqlCall call) {
            SqlCall newCall = Objects.requireNonNull((SqlCall) super.visit(call));
            if (newCall.getOperator().kind == SqlKind.SAFE_CAST) {
                return SqlSafeCastFunction.INSTANCE.createCall(newCall.getParserPosition(), newCall.getOperandList());
            }
            return newCall;
        }
    }

    /** Replace calls to Calcite's ARRAY_AGG with calls to {@link SqlArrayAggFunction} */
    static class ReplaceArrayAgg extends SqlShuttle {
        @Override
        public @org.checkerframework.checker.nullness.qual.Nullable SqlNode visit(SqlCall call) {
            SqlCall newCall = Objects.requireNonNull((SqlCall) super.visit(call));
            if (newCall.getOperator() == SqlLibraryOperators.ARRAY_AGG)
                return SqlArrayAggFunction.INSTANCE.createCall(newCall.getFunctionQuantifier(),
                        newCall.getParserPosition(), newCall.getOperandList());
            return newCall;
        }
    }

    /** Replace calls to Calcite's UNNEST with calls to {@link SqlLowercaseUnnestOperator} */
    static class ReplaceUnnest extends SqlShuttle {
        @Override
        public @org.checkerframework.checker.nullness.qual.Nullable SqlNode visit(SqlCall call) {
            SqlCall newCall = Objects.requireNonNull((SqlCall) super.visit(call));
            if (newCall.getOperator() instanceof SqlUnnestOperator unnest) {
                SqlUnnestOperator operator = unnest.withOrdinality ?
                        SqlLowercaseUnnestOperator.UNNEST_WITH_ORDINALITY : SqlLowercaseUnnestOperator.UNNEST;
                return operator.createCall(newCall.getParserPosition(), newCall.getOperandList());
            }
            return newCall;
        }
    }

    /** Rejects GROUP BY and ORDER BY a number that is not an integer.  Differs from Calcite, which
     * removes the fraction, and uses the result as the position of a column. */
    private class RejectNonIntegerPositions extends SqlBasicVisitor<Void> {
        void check(SqlNodeList list, String clause) {
            for (SqlNode node : list)
                this.check(node, clause);
        }

        void check(SqlNode node, String clause) {
            if (node instanceof SqlNumericLiteral literal && !literal.isInteger()) {
                SqlParserPos position = SqlToRelCompiler.this.sourcePositionRemap.apply(node.getParserPosition());
                throw new CompilationError(new SourcePositionRange(position), "Illegal expression",
                        "Constant " + literal + " indicating a column number in " + clause + " is not an integer");
            }
            switch (node.getKind()) {
                case DESCENDING, NULLS_FIRST, NULLS_LAST, GROUPING_SETS, ROLLUP, CUBE, ROW ->
                        ((SqlCall) node).getOperandList().forEach(operand -> this.check(operand, clause));
                default -> {}
            }
        }

        @Override
        public Void visit(SqlCall call) {
            if (call instanceof SqlSelect select && select.getGroup() != null)
                this.check(select.getGroup(), "GROUP BY");
            else if (call instanceof SqlOrderBy orderBy)
                this.check(orderBy.orderList, "ORDER BY");
            return super.visit(call);
        }
    }

    /** Rejects FILTER on an aggregate function that does not allow it, such as GROUPING.
     * The Calcite validator accepts such a call, but SqlToRelConverter cannot convert it. */
    private class RejectFilter extends SqlBasicVisitor<Void> {
        @Override
        public Void visit(SqlCall call) {
            if (call.getKind() == SqlKind.FILTER) {
                SqlCall aggregate = SqlValidatorUtil.flatten(call).aggregateCall;
                if (aggregate.getOperator() instanceof SqlAggFunction function && !function.allowsFilter()) {
                    SqlParserPos position = SqlToRelCompiler.this.sourcePositionRemap.apply(call.getParserPosition());
                    throw new CompilationError(new SourcePositionRange(position), "Illegal expression",
                            "FILTER cannot be applied to " + function.getName());
                }
            }
            return super.visit(call);
        }
    }

    /** Rejects a ROLLUP or CUBE that produces the same grouping set more than once, such as ROLLUP (a, a).
     * Calcite removes the duplicate sets, so the result has too few rows. */
    // TODO: remove this check when https://issues.apache.org/jira/browse/CALCITE-8128 is fixed
    private class RejectDuplicateGroupingSets extends SqlBasicVisitor<Void> {
        /** The columns of an operand, which can be a list, as in ROLLUP ((a, b), c) */
        List<SqlNode> columns(SqlNode operand) {
            if (operand instanceof SqlNodeList list)
                return list.getList();
            return operand.getKind() == SqlKind.ROW ? ((SqlCall) operand).getOperandList() : List.of(operand);
        }

        @Override
        public Void visit(SqlCall call) {
            switch (call.getKind()) {
                // DISTINCT removes the duplicate sets
                case GROUP_BY_DISTINCT -> { return null; }
                case ROLLUP, CUBE -> this.check(call);
                default -> {}
            }
            return super.visit(call);
        }

        /** An operand that adds no column to the other operands (for ROLLUP: to the previous ones)
         * produces a duplicate set */
        void check(SqlCall call) {
            List<SqlNode> operands = call.getOperandList();
            for (int i = 0; i < operands.size(); i++) {
                List<SqlNode> others = new ArrayList<>();
                for (int j = 0; j < (call.getKind() == SqlKind.ROLLUP ? i : operands.size()); j++)
                    if (j != i)
                        others.addAll(this.columns(operands.get(j)));
                boolean duplicate = this.columns(operands.get(i)).stream().allMatch(
                        column -> others.stream().anyMatch(other -> other.equalsDeep(column, Litmus.IGNORE)));
                if (duplicate) {
                    SqlParserPos position = SqlToRelCompiler.this.sourcePositionRemap.apply(
                            operands.get(i).getParserPosition());
                    throw new UnimplementedException(call.getKind() + " with a repeated column", 8537,
                            "Use GROUPING SETS instead", CalciteObject.create(position));
                }
            }
        }
    }

    /** Warns about the hints that the HintStrategyTable does not register; Calcite ignores them */
    private class WarnUnknownHints extends SqlBasicVisitor<Void> {
        @Override
        public Void visit(SqlCall call) {
            if (call instanceof SqlHint hint
                    && !KNOWN_HINTS.contains(hint.getName().toLowerCase(Locale.ROOT))) {
                SqlNode name = hint.operand(0);
                SqlParserPos position = SqlToRelCompiler.this.sourcePositionRemap.apply(name.getParserPosition());
                String supported = JOIN_HINTS.stream().sorted()
                        .map(Utilities::singleQuote)
                        .collect(Collectors.joining(", "));
                SqlToRelCompiler.this.errorReporter.reportWarning(new SourcePositionRange(position), UNKNOWN_HINT,
                        "Hint " + Utilities.singleQuote(hint.getName()) + " is ignored; the supported hints are "
                                + supported);
            }
            return super.visit(call);
        }
    }

    /** Warns about an ARRAY, MAP or VARIANT index that is a NULL literal; the result is always NULL */
    private class WarnNullIndex extends SqlBasicVisitor<Void> {
        @Override
        public Void visit(SqlCall call) {
            if (call.getKind() == SqlKind.ITEM && SqlUtil.isNullLiteral(call.operand(1), true)) {
                RelDataType type = SqlToRelCompiler.this.getValidator().getValidatedNodeTypeIfKnown(call.operand(0));
                String collection = null;
                if (type != null) {
                    collection = switch (type.getSqlTypeName()) {
                        case ARRAY -> "an ARRAY";
                        case MAP -> "a MAP";
                        case VARIANT -> "a VARIANT";
                        default -> null;
                    };
                }
                if (collection != null) {
                    SqlParserPos position = SqlToRelCompiler.this.sourcePositionRemap.apply(
                            call.operand(1).getParserPosition());
                    SqlToRelCompiler.this.errorReporter.reportWarning(new SourcePositionRange(position), NULL_INDEX,
                            "Indexing " + collection + " with NULL always produces NULL");
                }
            }
            return super.visit(call);
        }
    }

    SqlNode postParsingProcess(SqlNode node, boolean saveLines) {
        // Must run first: the other visitors recurse once per level of a set operation chain
        node = Objects.requireNonNull(new BalanceSetOperations().visitNode(node));
        node.accept(this.getExtraValidator());
        if (this.options.languageOptions.unaryPlusNoop) {
            RemoveUnaryNoop remove = new RemoveUnaryNoop();
            node = Objects.requireNonNull(remove.visitNode(node));
        }
        ReplacePositions replace = new ReplacePositions(!saveLines);
        node = Objects.requireNonNull(replace.visitNode(node));
        ReplaceSafeCasts replace1 = new ReplaceSafeCasts();
        node = Objects.requireNonNull(replace1.visitNode(node));
        ReplaceArrayAgg replace2 = new ReplaceArrayAgg();
        node = Objects.requireNonNull(replace2.visitNode(node));
        ReplaceUnnest replace3 = new ReplaceUnnest();
        node = Objects.requireNonNull(replace3.visitNode(node));
        node = Objects.requireNonNull(new Utf8Strings(this.sourcePositionRemap).visitNode(node));
        return node;
    }

    public SqlNode parse(String sql) throws SqlParseException {
        return this.parse(sql, true, true);
    }

    /** Given a list of statements separated by semicolons, parse all of them.
     * @param saveLines True if the lines are from the user program; false if they are internally generated.
     * @param postprocess If false, skip {@link #postParsingProcess(ParsedStatement)}. */
    public List<ParsedStatement> parseStatements(String statements, boolean saveLines, boolean postprocess)
            throws SqlParseException {
        SqlParser sqlParser = this.createSqlParser(statements, saveLines);
        List<ParsedStatement> result = new ArrayList<>();
        SqlNodeList sqlNodes = sqlParser.parseStmtList();
        for (SqlNode node: sqlNodes) {
            ParsedStatement stat = new ParsedStatement(node, saveLines);
            result.add(postprocess ? this.postParsingProcess(stat) : stat);
        }
        return result;
    }

    /** Validate a freshly parsed statement, and apply some rewrites. */
    public ParsedStatement postParsingProcess(ParsedStatement statement) {
        SqlNode node = this.postParsingProcess(statement.statement(), statement.visible());
        return new ParsedStatement(node, statement.visible());
    }

    public List<ParsedStatement> parseStatements(String statements) throws SqlParseException {
        return this.parseStatements(statements, true, true);
    }

    RelNode optimize(RelNode rel, boolean visible, RelBuilder relBuilder) {
        int level = 2;
        if (rel instanceof LogicalValues)
            // Less verbose for LogicalValues
            level = 4;

        final RelNode finalRel = rel;
        if (visible)
            Logger.INSTANCE.belowLevel(this, level)
                .append("Before optimizer")
                .increase()
                .appendSupplier(() -> getPlan(finalRel))
                .decrease()
                .newline();

        CalciteOptimizer optimizer = new CalciteOptimizer(
                this.options.languageOptions.optimizationLevel, relBuilder, this.errorReporter);
        if (this.optimizerHook != null)
            this.optimizerHook.accept(optimizer);
        RelNode input = rel;
        rel = DBSPCompiler.timed("Calcite.optimize", () -> optimizer.apply(input, this.options));
        RelNode finalRel1 = rel;
        if (visible)
            Logger.INSTANCE.belowLevel(this, level)
                .append("After optimizer ")
                .increase()
                .appendSupplier(() -> getPlan(finalRel1))
                .decrease()
                .newline();
        return rel;
    }

    /** The position of 'node' in the program that the user wrote */
    private SourcePositionRange getPositionRange(SqlNode node) {
        return new SourcePositionRange(this.sourcePositionRemap.apply(node.getParserPosition()));
    }

    private RelDataType createNullableType(RelDataType type) {
        return this.typeFactory.enforceTypeWithNullability(type, true);
    }

    private RelDataType deriveType(SqlDataTypeSpec typeSpec) {
        // The implementation of SqlDataTypeSpec.deriveType does not correctly handle
        // nullability of collection elements.
        SqlTypeNameSpec typeName = typeSpec.getTypeNameSpec();
        if (typeName instanceof SqlUserDefinedTypeNameSpec udtObject) {
            SqlIdentifier identifier = udtObject.getTypeName();
            ProgramIdentifier name = ProgramIdentifier.fromSqlId(identifier);
            if (this.udt.containsKey(name)) {
                this.usedDeclarations.useType(name);
                RelDataType result = Utilities.getExists(this.udt, name);
                Boolean nullable = typeSpec.getNullable();
                if (nullable != null && nullable)
                    result = this.createNullableType(result);
                return result;
            }

            RelDataType result =  typeName.deriveType(this.getValidator());
            if (typeSpec.getNullable() != null && typeSpec.getNullable())
                result = this.createNullableType(result);
            return result;
        }

        if (typeName instanceof SqlBasicTypeNameSpec) {
            Utf8Strings.checkType(typeName, this.sourcePositionRemap);
            RelDataType result = typeSpec.deriveType(this.getValidator());
            if (typeSpec.getNullable() != null && typeSpec.getNullable())
                result = this.createNullableType(result);
            return result;
        } else if (typeName instanceof SqlCollectionTypeNameSpec collection) {
            SqlTypeNameSpec elementTypeName = collection.getElementTypeName();
            SqlDataTypeSpec newSpec = new SqlDataTypeSpec(elementTypeName, null, true, SqlParserPos.ZERO);
            RelDataType elementType = this.specToRel(newSpec, false);
            elementType = this.createNullableType(elementType);
            // Don't need 'collectionType', but there is no other way to check whether the typeName is for an ARRAY
            RelDataType collectionType = collection.deriveType(this.getValidator());
            if (collectionType.getSqlTypeName() == SqlTypeName.ARRAY) {
                RelDataType result = this.typeFactory.createArrayType(elementType, -1);
                if (typeSpec.getNullable() != null && typeSpec.getNullable())
                    result = this.createNullableType(result);
                return result;
            } else {
                throw new UnimplementedException("Unsupported type", CalciteObject.create(collectionType));
            }
        } else if (typeName instanceof SqlRowTypeNameSpec row) {
            List<SqlIdentifier> fieldNames = row.getFieldNames();
            List<SqlDataTypeSpec> fieldTypes = row.getFieldTypes();
            List<RelDataType> fields = new ArrayList<>(fieldTypes.size());
            for (int i = 0; i < row.getArity(); i++) {
                SqlDataTypeSpec field = fieldTypes.get(i);
                RelDataType elementType = this.specToRel(field, false);
                // Nullability *can* be specified for ROW fields!
                fields.add(elementType);
            }
            RelDataType result = this.typeFactory.createStructType(
                    fields,
                    fieldNames.stream()
                            .map(SqlIdentifier::toString)
                            .collect(Collectors.toList()));
            if (typeSpec.getNullable() != null && typeSpec.getNullable())
                result = this.createNullableType(result);
            return result;
        } else if (typeName instanceof SqlMapTypeNameSpec map) {
            SqlDataTypeSpec key = map.getKeyType();
            SqlDataTypeSpec value = map.getValType();
            RelDataType keyType = this.specToRel(key, true);
            RelDataType valueType = this.specToRel(value, false);
            // keyType = this.createNullableType(keyType);
            valueType = this.createNullableType(valueType);
            RelDataType result = this.typeFactory.createMapType(keyType, valueType);
            if (typeSpec.getNullable() != null && typeSpec.getNullable())
                result = this.createNullableType(result);
            return result;
        } else {
            throw new UnimplementedException("Unsupported type: " + getSqlString(typeSpec),
                    CalciteObject.create(typeSpec.getTypeNameSpec().getParserPos()));
        }
    }

    /** Convert a type from Sql to Rel.  Insert user-defined types in the {@link SqlToRelCompiler#udt} map.
     * @param spec            Type specification in Sql representation.
     * @param neverNullable   If true never return a nullable type.  Used for primary keys and map key types. */
    public RelDataType specToRel(SqlDataTypeSpec spec, boolean neverNullable) {
        SqlTypeNameSpec typeSpec = spec.getTypeNameSpec();
        RelDataType result;

        result = this.deriveType(spec);
        TypeCompiler.checkRowFields(result, this.getPositionRange(spec));
        if (neverNullable) {
            result = this.typeFactory.createTypeWithNullability(result, false);
        }
        if (typeSpec instanceof SqlUserDefinedTypeNameSpec udtObject) {
            if (result.isStruct()) {
                // This enables us to run multiple tests at the same time which declare the same user-defined type.
                ProgramIdentifier name = new ProgramIdentifier(udtObject.toString() + this.typeFactory.id);
                if (!this.udt.containsKey(name)) {
                    Utilities.putNew(this.udt, name, result);
                }
                return result;
            }
        }
        return result;
    }

    /** True if the left data type can be cast to the right data type "trivially".
     * This includes:
     * - non-null to null
     * - char(n) to varchar */
    @SuppressWarnings("RedundantIfStatement")
    public boolean canBeTriviallyCastTo(RelDataTypeFactory typeFactory, RelDataType left, RelDataType right) {
        if (left.equals(right))
            return true;
        SqlTypeName leftName = left.getSqlTypeName();
        SqlTypeName rightName = right.getSqlTypeName();
        if (left.isNullable() && !right.isNullable())
            return false;
        if (leftName != rightName) {
            if (leftName == SqlTypeName.CHAR && rightName == SqlTypeName.VARCHAR) {
                if (right.getPrecision() == RelDataType.PRECISION_NOT_SPECIFIED) {
                    return true;
                }
            } else if (leftName == SqlTypeName.NULL && right.isNullable()) {
                return true;
            } else if (SqlTypeName.INT_TYPES.contains(leftName) && SqlTypeName.INT_TYPES.contains(rightName)) {
                if (left.getPrecision() <= right.getPrecision())
                    return true;
            }
            return false;
        }
        if (left.isStruct() != right.isStruct())
            return false;
        if (left.isStruct()) {
            if (left.getFieldCount() != right.getFieldCount())
                return false;
            List<RelDataTypeField> leftFields = left.getFieldList();
            List<RelDataTypeField> rightFields = right.getFieldList();
            for (int i = 0; i < left.getFieldCount(); i++) {
                RelDataTypeField lf = leftFields.get(i);
                RelDataTypeField rf = rightFields.get(i);
                if (!lf.getName().equals(rf.getName()))
                    return false;

                RelDataType lt = lf.getType();
                RelDataType rt = rf.getType();
                if (!canBeTriviallyCastTo(typeFactory, lt, rt))
                    return false;
            }
        } else if (left.getComponentType() != null) {
            Utilities.enforce(right.getComponentType() != null);
            return canBeTriviallyCastTo(typeFactory, left.getComponentType(), right.getComponentType());
        } else if (left.getKeyType() != null) {
            Utilities.enforce(right.getKeyType() != null);
            Utilities.enforce(left.getValueType() != null);
            Utilities.enforce(right.getValueType() != null);
            return canBeTriviallyCastTo(typeFactory, left.getKeyType(), right.getKeyType()) &&
                    canBeTriviallyCastTo(typeFactory, left.getValueType(), right.getValueType());
        } else {
            left = typeFactory.enforceTypeWithNullability(left, true);
            return left.equals(right);
        }
        return true;
    }

    List<ForeignKey> createForeignKeys(SqlCreateTable table) {
        List<ForeignKey> result = new ArrayList<>();
        // Extract foreign key information from two places:
        // - column declaration
        // - foreign key fields
        for (SqlNode cfk: table.columnsOrForeignKeys) {
            if (cfk instanceof SqlForeignKey fk) {
                ForeignKey.TableAndColumns thisTable = new ForeignKey.TableAndColumns(
                        new SourcePositionRange(fk.columnList.getParserPosition()),
                        new SqlFragmentIdentifier(table.name),
                        Linq.map(fk.columnList, c -> new SqlFragmentIdentifier((SqlIdentifier) c)));
                ForeignKey.TableAndColumns otherTable = new ForeignKey.TableAndColumns(
                        new SourcePositionRange(fk.otherColumnList.getParserPosition()),
                        new SqlFragmentIdentifier(fk.otherTable),
                        Linq.map(fk.otherColumnList, c -> new SqlFragmentIdentifier((SqlIdentifier) c)));
                ForeignKey foreignKey = new ForeignKey(thisTable, otherTable);
                result.add(foreignKey);
            } else if (cfk instanceof SqlExtendedColumnDeclaration decl) {
                for (int i = 0; i < decl.foreignKeyColumns.size(); i++) {
                    SqlIdentifier otherColumn = decl.foreignKeyColumns.get(i);
                    SqlIdentifier otherTable = decl.foreignKeyTables.get(i);
                    ForeignKey.TableAndColumns thisTable =
                            new ForeignKey.TableAndColumns(
                                    new SourcePositionRange(decl.name.getParserPosition()),
                                    new SqlFragmentIdentifier(table.name),
                                    Linq.list(new SqlFragmentIdentifier(decl.name)));
                    ForeignKey.TableAndColumns ot =
                            new ForeignKey.TableAndColumns(
                                    new SourcePositionRange(otherColumn.getParserPosition()),
                                    new SqlFragmentIdentifier(otherTable),
                                    Linq.list(new SqlFragmentIdentifier(otherColumn)));
                    ForeignKey foreignKey = new ForeignKey(thisTable, ot);
                    result.add(foreignKey);
                }
            }
        }
        return result;
    }

    @Nullable PropertyList createProperties(@Nullable SqlNodeList list) {
        if (list == null)
            return null;
        PropertyList result = new PropertyList();
        Utilities.enforce(list.size() % 2 == 0);
        for (int i = 0; i < list.size(); i += 2) {
            SqlNode inode = list.get(i);
            if (!(inode instanceof SqlCharStringLiteral key)) {
                this.errorReporter.reportError(new SourcePositionRange(inode.getParserPosition()),
                        "Expected a simple string", "Found " + Utilities.singleQuote(inode.toString()));
                continue;
            }
            SqlNode iiNode = list.get(i + 1);
            if (!(iiNode instanceof SqlCharStringLiteral value)) {
                this.errorReporter.reportError(new SourcePositionRange(iiNode.getParserPosition()),
                        "Expected a simple string", "Found " + Utilities.singleQuote(iiNode.toString()));
                continue;
            }

            result.addProperty(new SqlFragmentCharacterString(key), new SqlFragmentCharacterString(value));
        }
        return result;
    }

    RexNode validateLateness(SqlIdentifier columnName, SqlDataTypeSpec columnType,
                             SqlNode value, SourceFileContents sources) {
        // The generated SQL contains a reformatted copy of 'value', so problems are reported at all of 'value'
        UnaryOperator<SqlParserPos> remap = generated -> value.getParserPosition();
        try {
            /* We generate the following SQL:
              CREATE TABLE FELDERA_SYNTHESIZED_TABLE(column type);
              CREATE VIEW FELDERA_SYNTHESIZED_VIEW AS SELECT column - value FROM FELDERA_SYNTHESIZED_TABLE;
              and validate it. */
            String sql = "CREATE TABLE " + SYNTHESIZED_TABLE + "(\"" +
                    columnName + "\" " +
                    columnType + ");\n" +
                    "CREATE VIEW " + SYNTHESIZED_VIEW + " AS SELECT \"" +
                    columnName +
                    "\" - " + value +
                    " FROM " + SYNTHESIZED_TABLE + ";\n";
            Logger.INSTANCE.belowLevel(this, 4)
                    .newline()
                    .append(sql)
                    .newline();
            SqlToRelCompiler clone = new SqlToRelCompiler(this);
            clone.sourcePositionRemap = remap;
            List<ParsedStatement> list = clone.parseStatements(sql, false, true);
            RelStatement lastStatement = null;
            for (ParsedStatement node : list) {
                lastStatement = clone.compile(node, sources);
            }
            Utilities.enforce(lastStatement != null);
            Utilities.enforce(lastStatement instanceof CreateViewStatement);
            CreateViewStatement cv = (CreateViewStatement) lastStatement;
            RelNode node = cv.getRel();
            if (node instanceof LogicalTableScan) {
                // This means that a subtraction with 0 was reduced to a simple value
                Utilities.enforce(this.converter != null);
                return this.converter.convertExpression(value);
            }
            if (node instanceof LogicalProject project) {
                List<RexNode> projects = project.getProjects();
                if (projects.size() == 1) {
                    RexNode subtract = projects.get(0);
                    if (subtract.getKind() == SqlKind.CAST) {
                        subtract = ((RexCall) subtract).getOperands().get(0);
                    }
                    if (subtract instanceof RexCall call
                            && (call.getKind() == SqlKind.MINUS || call.getKind() == SqlKind.CHECKED_MINUS)) {
                        RexNode left = call.getOperands().get(0);
                        if (left instanceof RexInputRef) {
                            // This may include some casts
                            return call.getOperands().get(1);
                        }
                    } else {
                        // No subtraction: the simplifier removed a subtraction with 0,
                        // so the lateness must have been zero.
                        Utilities.enforce(this.converter != null);
                        return this.converter.convertExpression(value);
                    }
                }
            }
        } catch (CalciteContextException e) {
            throw rewriteException(e, remap);
        } catch (SqlParseException e) {
            // Do we need to rewrite other exceptions?
            throw new RuntimeException(e);
        }
        throw new CompilationError("Cannot subtract " + value + " from column " +
                ProgramIdentifier.fromSqlId(columnName).singleQuote() + " of type " +
                columnType, CalciteObject.create(value));
    }

    /** Forwards problems to another reporter and counts them */
    static class CountingReporter implements IErrorReporter {
        final IErrorReporter target;
        int problems;

        CountingReporter(IErrorReporter target) {
            this.target = target;
            this.problems = 0;
        }

        @Override
        public void setErrorContext(SourcePositionRange range) {
            this.target.setErrorContext(range);
        }

        @Override
        public void reportProblem(SourcePositionRange range, boolean warning, boolean continuation,
                                  String errorType, String message) {
            this.problems++;
            this.target.reportProblem(range, warning, continuation, errorType, message);
        }

        @Override
        public boolean hasErrors() {
            return this.target.hasErrors();
        }
    }

    /** Validate a column default value.  The validation of a literal depends only on its text,
     * so each distinct literal is validated once. */
    RexNode validateDefaultValue(SqlExtendedColumnDeclaration column,
                                 SqlNode value, SourceFileContents sources) {
        if (!(value instanceof SqlLiteral))
            return this.validateConstantExpression(column, value, sources, this.errorReporter);
        String text = value.toSqlString(OracleSqlDialect.DEFAULT).getSql();
        RexNode validated = this.validatedLiterals.get(text);
        if (validated != null)
            return validated;
        CountingReporter reporter = new CountingReporter(this.errorReporter);
        validated = this.validateConstantExpression(column, value, sources, reporter);
        // A literal whose validation reports a problem, or throws, is validated again at each
        // occurrence, which reports the problem at that occurrence
        if (reporter.problems == 0)
            this.validatedLiterals.put(text, validated);
        return validated;
    }

    /** Validate 'value', reporting problems to 'reporter' */
    RexNode validateConstantExpression(SqlExtendedColumnDeclaration column, SqlNode value,
                                       SourceFileContents sources, IErrorReporter reporter) {
        // The generated SQL contains a reformatted copy of 'value', so problems are reported at all of 'value'
        UnaryOperator<SqlParserPos> remap = generated -> value.getParserPosition();
        try {
            /* We generate the following SQL:
              CREATE VIEW FELDERA_SYNTHESIZED_VIEW AS SELECT expression;
              and validate it. */
            String sql = "CREATE VIEW " + SYNTHESIZED_VIEW + " AS SELECT " +
                    value.toSqlString(OracleSqlDialect.DEFAULT) + ";";
            Logger.INSTANCE.belowLevel(this, 4)
                    .newline()
                    .append(sql)
                    .newline();
            SqlToRelCompiler clone = new SqlToRelCompiler(this, reporter);
            clone.sourcePositionRemap = remap;
            List<ParsedStatement> list = clone.parseStatements(sql, false, true);
            RelStatement lastStatement = null;
            for (ParsedStatement node : list) {
                lastStatement = clone.compile(node, sources);
            }
            Utilities.enforce(lastStatement != null);
            Utilities.enforce(lastStatement instanceof CreateViewStatement);
            CreateViewStatement cv = (CreateViewStatement) lastStatement;
            RelNode node = cv.getRel();
            if (node instanceof LogicalValues) {
                Utilities.enforce(this.converter != null);
                return this.converter.convertExpression(value);
            }
            if (node instanceof LogicalProject project) {
                List<RexNode> projects = project.getProjects();
                if (projects.size() == 1) {
                    return projects.get(0);
                }
            }
        } catch (CalciteContextException e) {
            throw rewriteException(e, remap);
        } catch (SqlParseException e) {
            // Do we need to rewrite other exceptions?
            throw new RuntimeException(e);
        }
        throw new CompilationError("Cannot use " + value + " as default value for " +
                Utilities.singleQuote(column.name.getSimple()), CalciteObject.create(value));
    }

    List<RelColumnMetadata> createTableColumnsMetadata(
            SqlCreateTable ct, SqlIdentifier table, SourceFileContents sources) {
        SqlNodeList list = ct.columnsOrForeignKeys;
        List<RelColumnMetadata> result = new ArrayList<>();
        int index = 0;
        Map<String, SqlNode> columnDefinition = new HashMap<>();
        SqlPrimaryKey key = null;
        Map<String, SqlIdentifier> primaryKeys = new HashMap<>();
        // The PRIMARY KEY columns, and the first PRIMARY KEY column declaration
        List<RelDataTypeField> keyColumns = new ArrayList<>();
        SqlParserPos keyPosition = null;

        // First scan for standard style PRIMARY KEY constraints.
        for (SqlNode col: Objects.requireNonNull(list)) {
            if (col instanceof SqlPrimaryKey) {
                if (key != null) {
                    this.errorReporter.reportError(new SourcePositionRange(col.getParserPosition()),
                            "Duplicate key", "PRIMARY KEY already declared");
                    this.errorReporter.reportError(new SourcePositionRange(key.getParserPosition()),
                            "Duplicate key", "Previous declaration", true);
                    break;
                }
                key = (SqlPrimaryKey) col;
                if (key.operandCount() != 2) {
                    throw new InternalCompilerError("Expected 2 operands", CalciteObject.create(key));
                }
                SqlNode operand = key.operand(1);
                if (! (operand instanceof SqlNodeList)) {
                    throw new InternalCompilerError("Expected a list of columns", CalciteObject.create(operand));
                }
                for (SqlNode keyColumn : (SqlNodeList) operand) {
                    if (!(keyColumn instanceof SqlIdentifier identifier)) {
                        throw new InternalCompilerError("Expected an identifier",
                                CalciteObject.create(keyColumn));
                    }
                    String name = identifier.getSimple();
                    if (primaryKeys.containsKey(name)) {
                        this.errorReporter.reportError(new SourcePositionRange(identifier.getParserPosition()),
                                "Duplicate key column", "Column " + Utilities.singleQuote(name) +
                                " already declared as key");
                        this.errorReporter.reportError(new SourcePositionRange(primaryKeys.get(name).getParserPosition()),
                                "Duplicate key column", "Previous declaration", true);
                    }
                    primaryKeys.put(name, identifier);
                }
            }
        }

        // Scan again the rest of the columns.
        for (SqlNode col: Objects.requireNonNull(list)) {
            SqlIdentifier name;
            SqlDataTypeSpec typeSpec;
            boolean isPrimaryKey;
            RexNode lateness = null;
            RexNode defaultValue = null;
            SourcePositionRange defaultValueRange = null;
            if (col instanceof SqlExtendedColumnDeclaration cd) {
                name = cd.name;
                typeSpec = cd.dataType;
                if (cd.primaryKey && key != null) {
                    this.errorReporter.reportError(new SourcePositionRange(col.getParserPosition()),
                            "Duplicate key",
                            "Column " + Utilities.singleQuote(name.getSimple()) +
                                    " declared PRIMARY KEY in table with another PRIMARY KEY constraint");
                    this.errorReporter.reportError(new SourcePositionRange(key.getParserPosition()),
                            "Duplicate key", "PRIMARY KEYS declared as constraint", true);
                }
                boolean declaredPrimary = primaryKeys.containsKey(name.getSimple());
                isPrimaryKey = cd.primaryKey || declaredPrimary;
                if (declaredPrimary)
                    primaryKeys.remove(name.getSimple());
                if (cd.lateness != null) {
                    lateness = this.validateLateness(cd.name, cd.dataType, cd.lateness, sources);
                }
                if (cd.defaultValue != null) {
                    defaultValueRange = new SourcePositionRange(cd.defaultValue.getParserPosition());
                    defaultValue = DBSPCompiler.timed("Calcite.defaults",
                            () -> this.validateDefaultValue(cd, cd.defaultValue, sources));
                }
            } else if (col instanceof SqlPrimaryKey ||
                       col instanceof SqlForeignKey) {
                continue;
            } else {
                throw new UnimplementedException("Column constraint not yet implemented", 1198,
                        CalciteObject.create(col));
            }

            String colName = name.getSimple();
            SqlNode previousColumn = columnDefinition.get(colName);
            if (previousColumn != null) {
                this.errorReporter.reportError(new SourcePositionRange(name.getParserPosition()),
                        "Duplicate name", "Column with name " +
                                Utilities.singleQuote(colName) + " already defined");
                this.errorReporter.reportError(new SourcePositionRange(previousColumn.getParserPosition()),
                        "Duplicate name",
                        "Previous definition", true);
            } else {
                columnDefinition.put(colName, col);
            }
            RelDataType type = this.specToRel(typeSpec, false);
            SourcePositionRange position = new SourcePositionRange(typeSpec.getParserPosition());
            if (isPrimaryKey) {
                if (type.isNullable()) {
                    this.errorReporter.reportError(position,
                            "PRIMARY KEY cannot be nullable",
                            "PRIMARY KEY column " + Utilities.singleQuote(name.getSimple()) +
                                    " has type " + type + ", which is nullable");
                }
                SqlTypeName tn = type.getSqlTypeName();
                if (tn == SqlTypeName.ARRAY ||
                        tn == SqlTypeName.MULTISET ||
                        tn == SqlTypeName.MAP ||
                        tn == SqlTypeName.ROW ||
                        tn == SqlTypeName.VARIANT) {
                    this.errorReporter.reportError(new SourcePositionRange(typeSpec.getParserPosition()),
                            "Illegal PRIMARY KEY type",
                            "PRIMARY KEY column " + Utilities.singleQuote(name.getSimple()) +
                                    " cannot have type " + type);
                }
            }
            if (!this.options.languageOptions.unrestrictedIOTypes) {
                this.validateColumnType(false, position, type, name.getSimple(), table);
            }
            RelDataTypeField field = new RelDataTypeFieldImpl(
                    name.getSimple(), index++, type);
            RelColumnMetadata meta = new RelColumnMetadata(
                    CalciteObject.create(col), field, isPrimaryKey, Utilities.identifierIsQuoted(name),
                    lateness, defaultValue, defaultValueRange);
            result.add(meta);
            if (isPrimaryKey) {
                keyColumns.add(field);
                if (keyPosition == null)
                    keyPosition = col.getParserPosition();
            }
        }

        if (!primaryKeys.isEmpty()) {
            for (SqlIdentifier s: primaryKeys.values()) {
                this.errorReporter.reportError(new SourcePositionRange(s.getParserPosition()),
                        "No such column", "Key field " + Utilities.singleQuote(s.toString()) +
                                " does not correspond to a column");
            }
        }

        if (this.errorReporter.hasErrors())
            throw new CompilationError("aborting.");
        // Upserts and deletes find rows by comparing their keys for equality
        if (key != null)
            keyPosition = key.getParserPosition();
        if (keyPosition != null)
            WarnFloatingPointEquality.checkColumns(this.errorReporter,
                    new SourcePositionRange(keyPosition), "PRIMARY KEY", keyColumns);
        return result;
    }

    private void validateColumnType(boolean view, SourcePositionRange position, RelDataType type,
                                    String columnName, SqlIdentifier tableName) {
        SqlTypeFamily family = type.getSqlTypeName().getFamily();
        boolean illegal = family == SqlTypeFamily.INTERVAL_DAY_TIME ||
                family == SqlTypeFamily.INTERVAL_YEAR_MONTH;
        if (illegal) {
            String object = view ? "view" : "table";
            this.errorReporter.reportError(position,
                    "Unsupported column type",
                    "Column " + Utilities.singleQuote(columnName) + " of " + object + " " +
                            Utilities.singleQuote(tableName.getSimple()) +
                            " has type " + Utilities.singleQuote(type.getFullTypeString()) +
                            " which is currently not allowed in a " + object + ".");
        }
    }

    /** Report an error if the query of a view produces two columns with the same name */
    private void checkDuplicateColumns(SqlIdentifier viewName, RelRoot query) {
        Set<String> names = new HashSet<>();
        Set<String> duplicates = new LinkedHashSet<>();
        for (String name : query.fields.rightList()) {
            if (!names.add(name))
                duplicates.add(name);
        }
        if (duplicates.isEmpty())
            return;
        this.errorReporter.reportError(new SourcePositionRange(viewName.getParserPosition()),
                "Duplicate column",
                "View " + Utilities.singleQuote(viewName.getSimple()) + " has several columns with the same name: " +
                        duplicates.stream().map(Utilities::singleQuote).collect(Collectors.joining(", ")) +
                        ".\nUse AS to give each column a different name; the program does not allow duplicate names," +
                        " because it sets " + ProgramMetadata.ALLOW_DUPLICATE_COLUMNS + " to OFF");
    }

    @Nullable
    public List<RelColumnMetadata> createViewColumnsMetadata(
            CalciteObject node, SqlIdentifier viewName, RelRoot relRoot, @Nullable SqlNodeList columnNames,
            SqlCreateView.ViewKind kind, Map<ProgramIdentifier, SqlLateness> perColumnLateness,
            SourceFileContents sources) {
        Map<String, SqlNode> columnDefinition = new HashMap<>();
        List<RelColumnMetadata> columns = new ArrayList<>();
        RelDataType rowType = relRoot.rel.getRowType();
        SourcePositionRange position = new SourcePositionRange(viewName.getParserPosition());
        if (columnNames != null && columnNames.size() != relRoot.fields.size()) {
            this.errorReporter.reportError(position,
                    "Column count mismatch",
                    "View " + Utilities.singleQuote(viewName.getSimple()) +
                            " specifies " + columnNames.size() + " columns " +
                            " but query computes " + relRoot.fields.size() + " columns");
            return null;
        }
        if (columnNames == null && !this.allowDuplicateColumns)
            this.checkDuplicateColumns(viewName, relRoot);
        boolean error = false;
        Set<String> names = new HashSet<>();
        List<RelDataTypeField> fieldList = rowType.getFieldList();
        for (int index = 0; index < relRoot.fields.size(); index++) {
            RelDataTypeField field = fieldList.get(index);
            boolean nameIsQuoted;
            SqlIdentifier id = null;
            if (columnNames != null) {
                id = (SqlIdentifier) columnNames.get(index);
                String columnName = id.getSimple();
                nameIsQuoted = Utilities.identifierIsQuoted(id);
                field = new RelDataTypeFieldImpl(columnName, field.getIndex(), field.getType());

                SqlNode previousColumn = columnDefinition.get(columnName);
                if (previousColumn != null) {
                    this.errorReporter.reportError(new SourcePositionRange(id.getParserPosition()),
                            "Duplicate name", "Column with name " +
                                    Utilities.singleQuote(columnName) + " already defined");
                    this.errorReporter.reportError(new SourcePositionRange(previousColumn.getParserPosition()),
                            "Duplicate name",
                            "Previous definition", true);
                    error = true;
                } else {
                    columnDefinition.put(columnName, id);
                }
            } else {
                String name = field.getName();
                Utilities.enforce(names.add(name), () -> "SqlToRelConverter must give distinct names to columns");
                // This is a heuristic
                nameIsQuoted = ProgramIdentifier.needsQuotes(name);
            }

            if (id == null)
                id = new SqlIdentifier(field.getName(), SqlParserPos.ZERO);
            ProgramIdentifier colIdentifier = ProgramIdentifier.fromSqlId(id);
            RexNode lateness = null;
            if (perColumnLateness.containsKey(colIdentifier)) {
                SqlLateness sqlLateness = Utilities.getExists(perColumnLateness, colIdentifier);
                SqlDataTypeSpec typeSpec = SqlTypeUtil.convertTypeToSpec(field.getType());
                lateness = this.validateLateness(id, typeSpec, sqlLateness.getLateness(), sources);
            }

            RelColumnMetadata meta = new RelColumnMetadata(node,
                    field, false, nameIsQuoted, lateness, null, null);
            if (kind != SqlCreateView.ViewKind.LOCAL && !this.options.languageOptions.unrestrictedIOTypes)
                this.validateColumnType(true, position, field.getType(), field.getName(), viewName);
            columns.add(meta);
        }
        if (error)
            return null;
        return columns;
    }

    /** Visitor which extracts a function from a plan of the form
     * PROJECT expression
     *   SCAN table
     * This is used by the code that generates SQL user-defined functions. */
    static class ProjectExtractor extends RelVisitor {
        @Nullable RexNode body = null;

        <T> boolean visitIfMatches(RelNode node, Class<T> clazz, Consumer<T> method) {
            T value = ICastable.as(node, clazz);
            if (value != null) {
                method.accept(value);
                return true;
            }
            return false;
        }

        @SuppressWarnings("EmptyMethod")
        void visitScan(TableScan scan) {
            // assume that the entire row has exactly 1 field
            this.body = new RexInputRef(0, scan.getRowType());
        }

        void visitProject(LogicalProject project) {
            List<RexNode> fields = project.getProjects();
            Utilities.enforce(fields.size() == 1);
            this.body = fields.get(0);
        }

        @Override
        public void visit(RelNode node, int ordinal, @Nullable RelNode parent) {
            // First process children
            super.visit(node, ordinal, parent);
            boolean success =
                    this.visitIfMatches(node, LogicalTableScan.class, this::visitScan) ||
                    this.visitIfMatches(node, LogicalProject.class, this::visitProject);
            if (!success)
                // Anything else is an exception.  This can happen if e.g., someone uses queries in a UDF,
                // the grammar allows that.
                throw new UnimplementedException("User-defined function too complex", CalciteObject.create(node));
        }
    }

    @Nullable
    RexNode createFunction(SqlCreateFunctionDeclaration decl, SourceFileContents sources) {
        SqlNode body = decl.getBody();
        if (body == null)
            return null;

        int newLineNumber = 0;
        SqlParserPos position = body.getParserPosition();
        UnaryOperator<SqlParserPos> remap = UnaryOperator.identity();
        try {
            /* To compile a function like
              CREATE FUNCTION fun(a type0, b type1) returning type2 as expression;
              we generate the following SQL:
              CREATE TABLE FELDERA_SYNTHESIZED_TABLE(a type0, b type1);
              CREATE VIEW FELDERA_SYNTHESIZED_VIEW AS SELECT expression FROM FELDERA_SYNTHESIZED_TABLE;
              The generated code for the query select expression
              is used to obtain the body of the function.
            */
            StringBuilder builder = new StringBuilder();
            SqlWriter writer = new SqlPrettyWriter(SqlPrettyWriter.config(), builder);
            builder.append("CREATE TABLE ").append(SYNTHESIZED_TABLE).append("(");
            if (decl.getParameters().isEmpty())
                // Tables need to have at least one column, so create an unused one if needed
                builder.append("__unused__ INT");
            else
                decl.getParameters().unparse(writer, 0, 0);
            builder.append(");\n");
            builder.append("CREATE VIEW ").append(SYNTHESIZED_VIEW).append(" AS SELECT\n");
            newLineNumber = builder.toString().split("\n").length + 1;

            SourcePositionRange range = new SourcePositionRange(body.getParserPosition(), false);
            String bodyExpression = sources.getFragment(range, false);
            builder.append(bodyExpression);
            builder.append("\nFROM ").append(SYNTHESIZED_TABLE).append(";");

            String sql = builder.toString();
            Logger.INSTANCE.belowLevel(this, 4)
                    .newline()
                    .append(sql)
                    .newline();
            SqlToRelCompiler clone = new SqlToRelCompiler(this);
            int bodyStartLine = newLineNumber;
            remap = generated -> positionInFunctionBody(generated, bodyStartLine, position);
            clone.sourcePositionRemap = remap;
            List<ParsedStatement> list = clone.parseStatements(sql, true, true);
            RelStatement statement = null;
            for (ParsedStatement node : list) {
                statement = clone.compile(node, sources);
            }

            CreateViewStatement view = Objects.requireNonNull(statement).as(CreateViewStatement.class);
            Utilities.enforce(view != null);
            RelNode node = view.getRel();
            ProjectExtractor extractor = new ProjectExtractor();
            extractor.go(node);
            return Objects.requireNonNull(extractor.body);
        } catch (CalciteContextException e) {
            throw rewriteException(e, remap);
        } catch (SqlParseException e) {
            // Do we need to rewrite other exceptions?
            throw new RuntimeException(e);
        }
    }

    /** Replaces references to a recursive view's name by references to another view */
    static class ReplaceRecursiveViews extends SqlShuttle {
        final Set<ProgramIdentifier> usedViews = new HashSet<>();

        static class CallAndChild {
            final SqlCall call;
            int childIndex;

            public CallAndChild(SqlCall call) {
                this.call = call;
                this.childIndex = 0;
            }

            void nextChild() {
                ++this.childIndex;
            }

            boolean hasNextChild() {
                return this.childIndex < call.operandCount();
            }

            SqlNode getChild() {
                return call.operand(this.childIndex);
            }

            SqlKind getKind() {
                return this.call.getKind();
            }
        }

        final Map<ProgramIdentifier, DeclareViewStatement> declaredViews;
        final java.util.function.Function<ProgramIdentifier, ProgramIdentifier> getInputName;
        final List<CallAndChild> stack = new ArrayList<>();

        ReplaceRecursiveViews(HashMap<ProgramIdentifier, DeclareViewStatement> declaredViews,
                              java.util.function.Function<ProgramIdentifier, ProgramIdentifier> getInputName) {
            this.declaredViews = declaredViews;
            this.getInputName = getInputName;
        }

        @Override
        public @org.checkerframework.checker.nullness.qual.Nullable SqlNode visit(SqlCall call) {
            CallAndChild cc = new CallAndChild(call);
            this.stack.add(cc);
            CallCopyingArgHandler argHandler = new CallCopyingArgHandler(call, false);
            for (; cc.hasNextChild(); cc.nextChild()) {
                argHandler.visitChild(this, call, cc.childIndex, cc.getChild());
            }
            Utilities.removeLast(this.stack);
            return argHandler.result();
        }

        boolean inSelectFrom() {
            for (int i = 0; i < this.stack.size(); i++) {
                int index = this.stack.size() - i - 1;
                CallAndChild call = this.stack.get(index);
                if (call.call instanceof SqlBasicCall)
                    continue;
                if (call.getKind() == SqlKind.SELECT) {
                    return call.childIndex == SqlSelect.FROM_OPERAND;
                }
            }
            return false;
        }

        @Override
        public @org.checkerframework.checker.nullness.qual.Nullable SqlNode visit(SqlIdentifier id) {
            boolean inFrom = inSelectFrom();
            if (id.isSimple()) {
                ProgramIdentifier simple = ProgramIdentifier.fromSqlId(id);
                if (inFrom && this.declaredViews.containsKey(simple)) {
                    this.usedViews.add(simple);
                    id = id.setName(0, this.getInputName.apply(simple).name());
                }
            } else {
                SqlIdentifier component = id.getComponent(0);
                ProgramIdentifier simple = ProgramIdentifier.fromSqlId(component);
                if (this.declaredViews.containsKey(simple)) {
                    this.usedViews.add(simple);
                    id = id.setName(0, this.getInputName.apply(simple).name());
                }
            }
            return id;
        }
    }

    public static String getSqlString(SqlDataTypeSpec type) {
        StringBuilder builder = new StringBuilder();
        SqlWriter writer = new SqlPrettyWriter(SqlPrettyWriter.config(), builder);
        type.unparse(writer, 0, 0);
        return builder.toString();
    }

    static void appendPrecision(RelDataType type, StringBuilder builder) {
        if (type.getPrecision() != RelDataType.PRECISION_NOT_SPECIFIED)
            builder.append("(")
                    .append(type.getPrecision())
                    .append(")");
    }

    public static void toSql(RelDataType type, StringBuilder builder, boolean topLevel) {
        switch (type.getSqlTypeName()) {
            case BOOLEAN: builder.append("BOOLEAN"); break;
            case TINYINT: builder.append("TINYINT"); break;
            case SMALLINT: builder.append("SMALLINT"); break;
            case INTEGER: builder.append("INTEGER"); break;
            case BIGINT: builder.append("BIGINT"); break;
            case UTINYINT: builder.append("TINYINT UNSIGNED"); break;
            case USMALLINT: builder.append("SMALLINT UNSIGNED"); break;
            case UINTEGER: builder.append("INTEGER UNSIGNED"); break;
            case UBIGINT: builder.append("BIGINT UNSIGNED"); break;
            case DECIMAL:
                builder.append("DECIMAL(")
                        .append(type.getPrecision())
                        .append(", ")
                        .append(type.getScale());
                break;
            case REAL: builder.append("REAL"); break;
            case DOUBLE: builder.append("DOUBLE"); break;
            case DATE: builder.append("DATE"); break;
            case TIME:
                builder.append("TIME");
                appendPrecision(type, builder);
                break;
            case TIMESTAMP:
                builder.append("TIMESTAMP");
                appendPrecision(type, builder);
                break;
            case INTERVAL_YEAR: builder.append("INTERVAL YEAR"); break;
            case INTERVAL_YEAR_MONTH: builder.append("INTERVAL YEAR TO MONTH"); break;
            case INTERVAL_MONTH: builder.append("INTERVAL MONTH"); break;
            case INTERVAL_DAY: builder.append("INTERVAL DAY"); break;
            case INTERVAL_DAY_HOUR: builder.append("INTERVAL DAY TO HOUR"); break;
            case INTERVAL_DAY_MINUTE: builder.append("INTERVAL DAY TO MINUTE"); break;
            case INTERVAL_DAY_SECOND: builder.append("INTERVAL DAY TO SECOND"); break;
            case INTERVAL_HOUR: builder.append("INTERVAL HOUR"); break;
            case INTERVAL_HOUR_MINUTE: builder.append("INTERVAL HOUR TO MINUTE"); break;
            case INTERVAL_HOUR_SECOND: builder.append("INTERVAL HOUR TO SECOND"); break;
            case INTERVAL_MINUTE: builder.append("INTERVAL MINUTE"); break;
            case INTERVAL_MINUTE_SECOND: builder.append("INTERVAL MINUTE TO SECOND"); break;
            case INTERVAL_SECOND: builder.append("INTERVAL SECOND"); break;
            case CHAR:
                builder.append("CHAR(")
                        .append(type.getPrecision())
                        .append(")");
                break;
            case VARCHAR:
            case BINARY:
            case VARBINARY:
                builder.append("VARCHAR");
                appendPrecision(type, builder);
                break;
            case NULL:
                builder.append("NULL");
                break;
            case ARRAY:
                toSql(Objects.requireNonNull(type.getComponentType()), builder, false);
                builder.append(" ARRAY");
                break;
            case MAP:
                builder.append("MAP<");
                toSql(Objects.requireNonNull(type.getKeyType()), builder, false);
                builder.append(", ");
                toSql(Objects.requireNonNull(type.getValueType()), builder, false);
                builder.append(">");
                break;
            case ROW:
                boolean first = true;
                if (topLevel) {
                    for (var field: type.getFieldList()) {
                        if (!first)
                            builder.append(", ");
                        first = false;
                        builder.append(field.getName());
                        builder.append(" ");
                        toSql(field.getType(), builder, false);
                        if (!field.getType().isNullable())
                            builder.append(" NOT NULL");
                    }
                } else {
                    builder.append("ROW(");
                    for (var field : type.getFieldList()) {
                        if (!first)
                            builder.append(", ");
                        first = false;
                        builder.append(field.getName());
                        builder.append(" ");
                        toSql(field.getType(), builder, false);
                    }
                    builder.append(")");
                }
                break;
            case GEOMETRY:
                builder.append("GEOMETRY");
                break;
            case VARIANT:
                builder.append("VARIANT");
                break;
            case UUID:
                builder.append("UUID");
                break;
            default:
                builder.append(type.getFullTypeString());
                break;
        }
    }

    /** Replace references to recursive views that are not defined yet with
     *  references to some fictitious input tables. */
    SqlNode replaceRecursiveViews(SqlNode query) {
        HashMap<ProgramIdentifier, DeclareViewStatement> toReplace = new HashMap<>();
        for (var e : this.declaredViews.entrySet()) {
            if (this.definedViews.contains(e.getKey()))
                continue;
            Utilities.putNew(toReplace, e.getKey(), e.getValue());
        }
        if (toReplace.isEmpty())
            return query;
        ReplaceRecursiveViews rr = new ReplaceRecursiveViews(
                toReplace, DeclareViewStatement::inputViewName);
        query = rr.visitNode(query);
        this.usedViewDeclarations.addAll(rr.usedViews);
        return Objects.requireNonNull(query);
    }

    /** Position in the user's program of {@code generated}.  The function body starts at line
     * {@code bodyStartLine} of the generated program and at {@code body} in the user's program. */
    static SqlParserPos positionInFunctionBody(SqlParserPos generated, int bodyStartLine, SqlParserPos body) {
        int line = body.getLineNum() + generated.getLineNum() - bodyStartLine;
        int endLine = body.getLineNum() + generated.getEndLineNum() - bodyStartLine;
        // The body is copied verbatim, so only its first line is shifted to the right
        int column = generated.getColumnNum();
        if (generated.getLineNum() == bodyStartLine)
            column += body.getColumnNum() - 1;
        int endColumn = generated.getEndColumnNum();
        if (generated.getEndLineNum() == bodyStartLine)
            endColumn += body.getColumnNum() - 1;
        return new SqlParserPos(line, column, endLine, endColumn);
    }

    /** The exception {@code e}, raised while compiling SQL that the compiler generated,
     * with its position moved by {@code remap} into the user's program.
     * The message is built again, since Calcite writes the old position into it. */
    static CalciteContextException rewriteException(
            CalciteContextException e, UnaryOperator<SqlParserPos> remap) {
        SqlParserPos generated = new SqlParserPos(
                e.getPosLine(), e.getPosColumn(), e.getEndPosLine(), e.getEndPosColumn());
        SqlParserPos position = remap.apply(generated);
        int line = position.getLineNum();
        int column = position.getColumnNum();
        int endLine = position.getEndLineNum();
        int endColumn = position.getEndColumnNum();
        // Same context message as SqlUtil.newContextException
        var context = line == endLine && column == endColumn
                ? RESOURCE.validatorContextPoint(line, column)
                : RESOURCE.validatorContext(line, column, endLine, endColumn);
        CalciteContextException result = context.ex(Objects.requireNonNull(e.getCause()));
        result.setPosition(line, column, endLine, endColumn);
        return result;
    }

    private DropTableStatement compileDropTable(ParsedStatement node) {
        SqlDropTable dt = (SqlDropTable) node.statement();
        ProgramIdentifier tableName = ProgramIdentifier.fromSqlId(dt.name);
        boolean dropped = this.calciteCatalog.dropTable(tableName);
        if (!dt.ifExists && !dropped)
            throw new CompilationError("DROPping table " + tableName.singleQuote() + " which does not exist");
        return new DropTableStatement(node, tableName, dt.ifExists);
    }

    @Nullable
    private CreateIndexStatement compileCreateIndex(ParsedStatement node) {
        CalciteObject object = CalciteObject.create(node);
        SqlCreateIndex ci = (SqlCreateIndex) node.statement();
        if (ci.ifNotExists)
            throw new UnsupportedException("IF NOT EXISTS not supported for CREATE INDEX", object);
        if (ci.getReplace())
            throw new UnsupportedException("OR REPLACE not supported for CREATE INDEX", object);
        Map<ProgramIdentifier, SqlIdentifier> columns = new HashMap<>();
        if (ci.columns.isEmpty()) {
            this.errorReporter.reportError(new SourcePositionRange(ci.getParserPosition()),
                    "Invalid statement",
                    "Empty column set in CREATE INDEX statement ");
            return null;
        }
        boolean success = true;
        for (SqlNode col: ci.columns) {
            Utilities.enforce(col instanceof SqlIdentifier);
            SqlIdentifier id = (SqlIdentifier) col;
            ProgramIdentifier pid = ProgramIdentifier.fromSqlId(id);
            if (columns.containsKey(pid)) {
                SqlIdentifier previous = columns.get(pid);
                this.errorReporter.reportError(new SourcePositionRange(col.getParserPosition()),
                        "Duplicated name",
                        "Column " + pid.singleQuote() + " duplicated in index");
                this.errorReporter.reportError(new SourcePositionRange(previous.getParserPosition()),
                        "Previous definition", "", true);
                success = false;
            } else {
                Utilities.putNew(columns, pid, id);
            }
        }
        if (!success)
            return null;
        var result = new CreateIndexStatement(node, ProgramIdentifier.fromSqlId(ci.name), ci);
        success = this.calciteCatalog.addDefinition(result.indexName, this.errorReporter, result);
        if (!success)
            return null;
        return result;
    }

    @Nullable
    private CreateTableStatement compileCreateTable(ParsedStatement node, SourceFileContents sources) {
        CalciteObject object = CalciteObject.create(node);
        SqlCreateTable ct = (SqlCreateTable) node.statement();
        if (ct.ifNotExists)
            throw new UnsupportedException("IF NOT EXISTS not supported for CREATE TABLE", object);
        if (ct.getReplace())
            throw new UnsupportedException("REPLACE not supported for CREATE TABLE", object);
        ProgramIdentifier tableName = ProgramIdentifier.fromSqlId(ct.name);
        if (node.visible() && this.functionExists(tableName.name())) {
            this.errorReporter.reportError(new SourcePositionRange(ct.name.getParserPosition()),
                    "Reserved name",
                    "Table " + tableName.singleQuote() +
                            " has the same name as a predefined function");
            return null;
        }
        List<RelColumnMetadata> cols = this.createTableColumnsMetadata(ct, ct.name, sources);
        @Nullable PropertyList properties = this.createProperties(ct.tableProperties);
        Properties props = null;
        if (properties != null) {
            List<ProgramIdentifier> primaryKey = Linq.map(
                    Linq.where(cols, col -> col.isPrimaryKey), RelColumnMetadata::getName);
            properties.checkDuplicates(this.errorReporter);
            for (var prop: properties) {
                this.validateTableProperty(tableName, primaryKey, prop.getKey(), prop.getValue());
            }
            props = new Properties(properties);
        }
        List<ForeignKey> fk = this.createForeignKeys(ct);
        CreateTableStatement table = new CreateTableStatement(node, tableName, cols, fk, props);
        boolean success = this.calciteCatalog.addTable(table, this.errorReporter);
        if (!success)
            return null;
        return table;
    }

    /** Rejects a name that the generated Rust code cannot use as an identifier.
     * @param kind  SQL construct that the name belongs to, for the error message. */
    static void validateUserDefinedName(String kind, SqlIdentifier name) {
        String simple = name.getSimple();
        SourcePositionRange range = new SourcePositionRange(name.getParserPosition());
        if (Utilities.isRustReserved(simple))
            throw new CompilationError(range, "Illegal name",
                    kind + " name " + Utilities.singleQuote(simple) + " is reserved in Rust");
        if (!Utilities.isLegalRustIdentifier(simple))
            throw new CompilationError(range, "Illegal name",
                    kind + " name " + Utilities.singleQuote(simple) +
                            " can contain only letters, digits, and '_', and must start with a letter or '_'");
    }

    public CreateAggregateStatement compileCreateAggregate(ParsedStatement node, SourceFileContents ignoredSources) {
        SqlCreateAggregate decl = (SqlCreateAggregate) node.statement();
        CalciteObject object = CalciteObject.create(node);
        if (decl.ifNotExists)
            throw new UnsupportedException("IF NOT EXISTS not supported for CREATE AGGREGATE", object);
        if (decl.getReplace())
            throw new UnsupportedException("REPLACE not supported for CREATE AGGREGATE", object);
        validateUserDefinedName("Aggregate", decl.getName());
        UsedDeclarations.Declaration declaration = this.usedDeclarations.start(
                UsedDeclarations.DeclarationKind.AGGREGATE, decl.getName());
        List<Map.Entry<String, RelDataType>> parameters = Linq.map(
                decl.getParameters(), param -> {
                    SqlAttributeDefinition attr = (SqlAttributeDefinition) param;
                    validateUserDefinedName("Parameter", attr.name);
                    String name = attr.name.getSimple();
                    RelDataType type = this.specToRel(attr.dataType, false);
                    return new MapEntry<>(name, type);
                });
        RelDataType structType = this.typeFactory.createStructType(parameters);
        SqlDataTypeSpec retType = decl.getReturnType();
        RelDataType returnType = this.specToRel(retType, false);
        Boolean nullableResult = retType.getNullable();
        if (nullableResult != null && nullableResult)
            returnType = this.createNullableType(returnType);
        SqlUserDefinedAggregationFunction function = this.customFunctions.createAggregate(
                object, decl.getName(), decl.isLinear(), structType, returnType);
        this.usedDeclarations.end();
        this.usedDeclarations.defineOperator(function, declaration);
        return new CreateAggregateStatement(node, function);
    }

    public CreateFunctionStatement compileCreateFunction(ParsedStatement node, SourceFileContents sources) {
        SqlCreateFunctionDeclaration decl = (SqlCreateFunctionDeclaration) node.statement();
        CalciteObject object = CalciteObject.create(node);
        if (decl.ifNotExists)
            throw new UnsupportedException("IF NOT EXISTS not supported for CREATE FUNCTION", object);
        if (decl.getReplace())
            throw new UnsupportedException("OR REPLACE not supported for CREATE FUNCTION", object);
        validateUserDefinedName("Function", decl.getName());
        UsedDeclarations.Declaration declaration = this.usedDeclarations.start(
                UsedDeclarations.DeclarationKind.FUNCTION, decl.getName());
        List<Map.Entry<String, RelDataType>> parameters = Linq.map(
                decl.getParameters(), param -> {
                    SqlAttributeDefinition attr = (SqlAttributeDefinition) param;
                    validateUserDefinedName("Parameter", attr.name);
                    String name = attr.name.getSimple();
                    RelDataType type = this.specToRel(attr.dataType, false);
                    return new MapEntry<>(name, type);
                });
        RelDataType structType = this.typeFactory.createStructType(parameters);
        SqlDataTypeSpec retType = decl.getReturnType();
        RelDataType returnType = this.specToRel(retType, false);
        Boolean nullableResult = retType.getNullable();
        if (nullableResult != null && nullableResult)
            returnType = this.createNullableType(returnType);
        RexNode bodyExp = this.createFunction(decl, sources);
        ExternalFunction function = this.customFunctions.createUDF(
                CalciteObject.create(node), decl.getName(), structType, returnType, bodyExp);
        this.usedDeclarations.end();
        this.usedDeclarations.defineOperator(function, declaration);
        return new CreateFunctionStatement(node, function);
    }

    /** Validates 'query'.  A set operation chain with mixed column types is validated
     * in the left-deep form, since its casts depend on the grouping. */
    public SqlNode validate(SqlNode query) {
        query.accept(new RejectNonIntegerPositions());
        try {
            return this.getValidator().validate(query);
        } catch (BalanceSetOperations.MixedTypes ex) {
            return this.getValidator().validate(BalanceSetOperations.leftDeep(query));
        }
    }

    RelRoot sqlToRel(SqlNode node) {
        SqlToRelConverter converter = this.getConverter();
        // Wrap the string literals with characters above U+FFFF in calls to a
        // fictitious function, to prevent Calcite from computing with Java
        // Strings, which count each such character as two UTF-16 code units.
        SqlNode wrappedStringLiterals = Objects.requireNonNull(
                node.accept(new NonBmpLiterals(this.sourcePositionRemap)));
        // Phase names with a "Calcite." prefix measure parts of the "Calcite" phase
        SqlNode validated = DBSPCompiler.timed("Calcite.validate",
                () -> this.validate(wrappedStringLiterals));
        validated.accept(new WarnFloatingPointEquality(
                this.getValidator(), this.errorReporter, this.sourcePositionRemap));
        validated.accept(new RejectFilter());
        validated.accept(new RejectDuplicateGroupingSets());
        validated.accept(new WarnUnknownHints());
        validated.accept(new WarnNullIndex());
        validated.accept(this.usedDeclarations.recordCalls());
        return DBSPCompiler.timed("Calcite.toRel", () -> converter.convertQuery(validated, false, true));
    }

    void validateViewProperty(ProgramIdentifier view, SqlCreateView.ViewKind viewKind,
                              SqlFragment key, SqlFragment value) {
        CalciteObject node = CalciteObject.create(key.getParserPosition());
        String keyString = key.getString();
        switch (keyString) {
            case CreateViewStatement.EMIT_FINAL:
                // Actual value validated elsewhere
                break;
            case "connectors":
                this.validateConnectorsProperty(node, false, view, List.of(), viewKind, key, value);
                break;
            default:
                throw new CompilationError("Unknown view property " + Utilities.singleQuote(keyString), node);
        }
    }

    void validateBooleanProperty(CalciteObject node, SqlFragment key, SqlFragment value) {
        String vs = value.getString();
        if (vs.equalsIgnoreCase("true") || vs.equalsIgnoreCase("false"))
            return;
        throw new CompilationError("Expected a boolean value for property " +
                Utilities.singleQuote(key.getString()), node);
    }

    void validateNumericProperty(CalciteObject node, SqlFragment key, SqlFragment value) {
        String vs = value.getString();
        try {
            Long.parseLong(vs);
        } catch (NumberFormatException ex) {
            throw new CompilationError("Expected a numeric value for property " +
                    Utilities.singleQuote(key.getString()), node);
        }
    }

    static SourcePositionRange elementPositionRange(SqlFragment value, String path, boolean toValue) {
        String json = value.getString();
        SourcePosition pos = Utilities.jsonPointerLocation(json, path, toValue);
        if (pos == null)
            return value.getSourcePosition();
        else
            return pos.asRange().relativeTo(value.getSourcePosition().start);
    }

    /** @param primaryKey Primary key columns of the table; empty for a view or for a table
     *                    without a primary key.
     *  @param viewKind   Kind of the view; null for a table. */
    @SuppressWarnings("unused")
    void validateConnectorsProperty(CalciteObject ignored, boolean isTable, ProgramIdentifier tableView,
                                    List<ProgramIdentifier> primaryKey,
                                    @Nullable SqlCreateView.ViewKind viewKind,
                                    SqlFragment keyIgnored, SqlFragment value) {
        final String json = value.getString();
        final Result<JsonNode> jsonNode = Utilities.validateJson(json);
        if (jsonNode.isOk()) {
            if (!jsonNode.ok().isArray())
                throw new CompilationError("Expected an array value for 'connectors'", value.getSourcePosition());
            int index = 1;
            final Set<String> names = new HashSet<>();
            final String objectName = (isTable ? "table " : "view ") + tableView.singleQuote();
            if (viewKind == SqlCreateView.ViewKind.LOCAL && !jsonNode.ok().isEmpty()) {
                // The compiler builds no sink for a local view, so such a connector never emits data
                SourcePositionRange pos = elementPositionRange(value, "/0", false);
                throw new CompilationError(pos, "Connector on LOCAL VIEW",
                        "LOCAL VIEW (" + objectName + ") is not an output of the pipeline, so it cannot have connectors.\n" +
                        "Use CREATE VIEW or CREATE MATERIALIZED VIEW instead");
            }
            for (Iterator<JsonNode> it = jsonNode.ok().elements(); it.hasNext(); index++) {
                final String path = "/" + (index-1);
                final JsonNode connector = it.next();
                final JsonNode name = connector.get("name");
                if (name == null) {
                    SourcePositionRange pos = elementPositionRange(value, path, false);
                    this.errorReporter.reportWarning(pos, "Unnamed connector",
                            "Connector nr. " + index + " for " + objectName + " does not have a name.\n" +
                                    "It is recommended to name all connectors using the \"name\" property; names will be required in the future.");
                } else {
                    if (!name.isTextual()) {
                        SourcePositionRange pos = elementPositionRange(value, "/" + (index-1) + "/name", true);
                        throw new CompilationError("Expected a string value for the connector \"name\" property",
                                pos);
                    }
                    if (names.contains(name.asText())) {
                        SourcePositionRange pos = elementPositionRange(value, path + "/name", true);
                        throw new CompilationError("Two connectors for the same " + objectName +
                                " cannot have the same name: " + Utilities.singleQuote(name.asText()), pos);
                    }
                    names.add(name.asText());
                }
                JsonNode softDelete = connector.get(CreateTableStatement.SOFT_DELETE);
                if (softDelete != null && softDelete.asBoolean(false)) {
                    String sd = path + "/" + CreateTableStatement.SOFT_DELETE;
                    if (!isTable) {
                        SourcePositionRange pos = elementPositionRange(value, sd, true);
                        throw new CompilationError("\"" + CreateTableStatement.SOFT_DELETE +
                                "\" property for " + objectName +
                                " must be attached to a table: soft deletes apply to the records a" +
                                " connector ingests", pos);
                    }
                    if (!primaryKey.isEmpty()) {
                        SourcePositionRange pos = elementPositionRange(value, sd, true);
                        throw new CompilationError("\"" + CreateTableStatement.SOFT_DELETE +
                                "\" property cannot be used for " + objectName +
                                ", which has a primary key (" +
                                String.join(", ", Linq.map(primaryKey, ProgramIdentifier::name)) +
                                "); soft deletes are only supported for tables without a primary key", pos);
                    }
                }
                JsonNode sendSnapshot = connector.get(CreateViewStatement.SEND_SNAPSHOT);
                if (sendSnapshot != null && sendSnapshot.asBoolean(false)
                        && !isTable && viewKind != SqlCreateView.ViewKind.MATERIALIZED) {
                    // The pipeline stores the contents of a view only when the view is materialized
                    SourcePositionRange pos = elementPositionRange(value,
                            path + "/" + CreateViewStatement.SEND_SNAPSHOT, true);
                    throw new CompilationError("\"" + CreateViewStatement.SEND_SNAPSHOT +
                            "\" property for " + objectName +
                            " requires a materialized view; declare the view with CREATE MATERIALIZED VIEW", pos);
                }
                JsonNode preprocessor = connector.get(CreateTableStatement.PREPROCESSOR);
                if (preprocessor != null) {
                    if (!isTable) {
                        SourcePositionRange pos = elementPositionRange(value, ".", false);
                        throw new CompilationError("\"preprocessor\" property for " +
                                objectName + " must be attached to a table", pos);
                    }
                    String pp = path + "/preprocessor";
                    if (!preprocessor.isArray()) {
                        SourcePositionRange pos = elementPositionRange(value, pp, false);
                        throw new CompilationError("\"preprocessor\" property for " +
                                objectName + " must be an array", pos);
                    }
                    ArrayNode preprocessors = (ArrayNode) preprocessor;
                    if (preprocessors.size() != 1) {
                        SourcePositionRange pos = elementPositionRange(value, pp, false);
                        throw new CompilationError("\"preprocessor\" property for " +
                                objectName + " must be an array with exactly 1 element", pos);
                    }
                    JsonNode preConf = preprocessors.get(0);
                    String pp0 = pp + "/0";
                    if (!preConf.has("name")) {
                        SourcePositionRange pos = elementPositionRange(value, pp0, false);
                        throw new CompilationError("Preprocessor must have a field \"name\"", pos);
                    }
                    if (!preConf.get("name").isTextual()) {
                        SourcePositionRange pos = elementPositionRange(value, pp0 + "/name", true);
                        throw new CompilationError("Preprocessor field \"name\" must be a string", pos);
                    }
                    String preName = preConf.get("name").asText();
                    if (!Utilities.isLegalRustIdentifier(preName)) {
                        SourcePositionRange pos = elementPositionRange(value, pp0 + "/name", true);
                        throw new CompilationError("The value of Preprocessor field \"name\": "
                                + Utilities.doubleQuote(preName, false) + " must be a legal Rust identifier", pos);
                    }
                    if (!preConf.has(CreateTableStatement.MESSAGE_ORIENTED)) {
                        SourcePositionRange pos = elementPositionRange(value, pp0, false);
                        throw new CompilationError("Preprocessor must have a field " +
                                Utilities.doubleQuote(CreateTableStatement.MESSAGE_ORIENTED, false), pos);
                    }
                    if (!preConf.get(CreateTableStatement.MESSAGE_ORIENTED).isBoolean()) {
                        SourcePositionRange pos = elementPositionRange(value, pp0 + "/" +
                                CreateTableStatement.MESSAGE_ORIENTED, true);
                        throw new CompilationError("Preprocessor field " +
                                Utilities.doubleQuote(CreateTableStatement.MESSAGE_ORIENTED, false) +
                                " must be a Boolean value", pos);
                    }
                    if (!preConf.has("config") || !preConf.get("config").isObject()) {
                        SourcePositionRange pos = elementPositionRange(value, pp0 + "/config", true);
                        throw new CompilationError("Preprocessor field \"config\" must be a JSON object", pos);
                    }
                }
                JsonNode postprocessor = connector.get(CreateViewStatement.POSTPROCESSOR);
                if (postprocessor != null) {
                    if (isTable) {
                        SourcePositionRange pos = elementPositionRange(value, ".", false);
                        throw new CompilationError("\"postprocessor\" property for " +
                                objectName + " must be attached to a view", pos);
                    }
                    String pp = path + "/postprocessor";
                    if (!postprocessor.isArray()) {
                        SourcePositionRange pos = elementPositionRange(value, pp, false);
                        throw new CompilationError("\"postprocessor\" property for " +
                                objectName + " must be an array", pos);
                    }
                    ArrayNode postprocessors = (ArrayNode) postprocessor;
                    if (postprocessors.size() != 1) {
                        SourcePositionRange pos = elementPositionRange(value, pp, false);
                        throw new CompilationError("\"postprocessor\" property for " +
                                objectName + " must be an array with exactly 1 element", pos);
                    }
                    JsonNode postConf = postprocessors.get(0);
                    String pp0 = pp + "/0";
                    if (!postConf.has("name")) {
                        SourcePositionRange pos = elementPositionRange(value, pp0, false);
                        throw new CompilationError("Postprocessor must have a field \"name\"", pos);
                    }
                    if (!postConf.get("name").isTextual()) {
                        SourcePositionRange pos = elementPositionRange(value, pp0 + "/name", true);
                        throw new CompilationError("Postprocessor field \"name\" must be a string", pos);
                    }
                    String postName = postConf.get("name").asText();
                    if (!Utilities.isLegalRustIdentifier(postName)) {
                        SourcePositionRange pos = elementPositionRange(value, pp0 + "/name", true);
                        throw new CompilationError("The value of Postprocessor field \"name\": "
                                + Utilities.doubleQuote(postName, false) + " must be a legal Rust identifier", pos);
                    }
                    if (!postConf.has("config") || !postConf.get("config").isObject()) {
                        SourcePositionRange pos = elementPositionRange(value, pp0 + "/config", true);
                        throw new CompilationError("Postprocessor field \"config\" must be a JSON object", pos);
                    }
                }
                ConnectorValidator.validateFormatConfig(connector, path, isTable, json,
                        value.getSourcePosition().start, this.errorReporter);
                ConnectorValidator.validateTransportConfig(connector, path, isTable, json,
                        value.getSourcePosition().start, this.errorReporter);
            }
        } else {
            var error = jsonNode.err();
            SourcePositionRange range = value.getSourcePosition();
            if (error.range().isValid()) {
                SourcePositionRange errRange = error.range();
                range = errRange.relativeTo(range.start);
            }
            throw new CompilationError("'connectors' is not legal JSON: " + error.error(), range);
        }
    }

    /** @param primaryKey Primary key columns of {@code table}; empty if it has no primary key. */
    void validateTableProperty(ProgramIdentifier table, List<ProgramIdentifier> primaryKey,
                               SqlFragment key, SqlFragment value) {
        CalciteObject node = CalciteObject.create(key.getParserPosition());
        String keyString = key.getString();
        switch (key.getString()) {
            case CreateTableStatement.MATERIALIZED:
            case CreateTableStatement.APPEND_ONLY:
            case CreateTableStatement.SKIP_UNUSED_COLUMNS:
                this.validateBooleanProperty(node, key, value);
                break;
            case CreateTableStatement.CONNECTORS:
                this.validateConnectorsProperty(node, true, table, primaryKey, null, key, value);
                break;
            case CreateTableStatement.EXPECTED_SIZE:
                this.validateNumericProperty(node, key, value);
                break;
            default:
                throw new CompilationError("Unknown table property " + Utilities.singleQuote(keyString), node);
        }
    }

    /** Convert a plan to a human-readable string. */
    public static String toString(final RelNode rel, SqlExplainLevel detailLevel, boolean expand) {
        final StringWriter sw = new StringWriter();
        final RelWriter planWriter = new RelWriterImpl(new PrintWriter(sw), detailLevel, false, expand);
        rel.explain(planWriter);
        return sw.toString();
    }

    /** If the statement is a CREATE VIEW whose query has top-level
     * common table expressions, convert each into a LOCAL VIEW.
     * Returns null if the rewrite does not apply. */
    @Nullable
    public List<ParsedStatement> hoistCtes(ParsedStatement statement) {
        return new CteToLocalViews(this).apply(statement);
    }

    @Nullable
    public CreateViewStatement compileCreateView(
            ParsedStatement node, Map<ProgramIdentifier, SqlLateness> lateness,
            SourceFileContents sources) {
        return this.compileCreateView(node, lateness, sources, false);
    }

    /** Compile a CREATE VIEW statement.
     * @param lateness      Lateness declared for the view's columns.
     * @param allowCteRetry If true and the optimized plan cannot be
     *                      decorrelated, but the query has hoistable CTEs,
     *                      throw {@link CteToLocalViews.Retry}. */
    @Nullable
    public CreateViewStatement compileCreateView(
            ParsedStatement node, Map<ProgramIdentifier, SqlLateness> lateness,
            SourceFileContents sources, boolean allowCteRetry) {
        CalciteObject object = CalciteObject.create(node);
        SqlCreateView cv = (SqlCreateView) node.statement();
        SqlNode query = cv.query;
        if (cv.getReplace())
            throw new UnsupportedException("OR REPLACE not supported for CREATE VIEW", object);
        if (cv.ifNotExists)
            throw new UnsupportedException("IF NOT EXISTS not supported for CREATE VIEW", object);
        if (node.visible())
            Logger.INSTANCE.belowLevel(this, 2)
                .appendSupplier(node.statement()::toString)
                .newline();
        query = this.replaceRecursiveViews(query);
        RelRoot relRoot = this.sqlToRel(query);
        List<RelColumnMetadata> columns = this.createViewColumnsMetadata(CalciteObject.create(node),
                cv.name, relRoot, cv.columnList, cv.viewKind, lateness, sources);
        ProgramIdentifier viewName = ProgramIdentifier.fromSqlId(cv.name);
        if (columns == null)
            // error
            return null;
        @Nullable PropertyList viewProperties = this.createProperties(cv.viewProperties);
        int emitFinal = -1;
        Properties props = null;
        if (viewProperties != null) {
            viewProperties.checkDuplicates(this.errorReporter);
            SqlFragment materialized = viewProperties.getPropertyValue(CreateViewStatement.MATERIALIZED);
            if (materialized != null) {
                this.errorReporter.reportWarning(materialized.getSourcePosition(),
                        "Materialized property not used",
                        "The 'materialized' property for views is not used, " +
                                "please use 'CREATE MATERIALIZED VIEW' instead");
            }

            SqlFragment val = viewProperties.getPropertyValue(CreateViewStatement.EMIT_FINAL);
            if (val != null) {
                ProgramIdentifier canonical =
                        new ProgramIdentifier(options.canonicalName(
                                val.getString(), false));
                for (int i = 0; i < columns.size(); i++) {
                    if (columns.get(i).getName().equals(canonical)) {
                        emitFinal = i;
                        break;
                    }
                }
                if (emitFinal < 0) {
                    this.errorReporter.reportError(
                            new SourcePositionRange(val.getParserPosition()),
                            "Illegal column name",
                            "Column " + canonical.singleQuote() +
                                    " not found in " + viewName.singleQuote());
                }
            }

            for (var prop: viewProperties) {
                this.validateViewProperty(viewName, cv.viewKind, prop.getKey(), prop.getValue());
            }
            props = new Properties(viewProperties);
        }

        // System.out.println(getPlan(relRoot.rel));
        // A join hint names an input by its alias, e.g., broadcast(x).  The hints are processed in 3 steps:
        // 1. FelderaSqlToRelConverter adds an ALIAS hint to each relation that has an alias.
        // 2. RewriteJoinAnnotations uses the ALIAS hints to replace broadcast(x) with broadcast(0, x),
        //    where 0 is the input number.
        // 3. RemoveAliases removes the ALIAS hints.  No later step needs them, and they prevent
        //    the optimizer from merging identical plans.
        RewriteJoinAnnotations joinConverter = new RewriteJoinAnnotations(this.errorReporter);
        RelNode converted = joinConverter.visit(relRoot.rel);
        joinConverter.done();
        converted = converted.accept(new RewriteJoinAnnotations.RemoveAliases());
        relRoot = relRoot.withRel(converted);

        // Convert plan to use checked arithmetic
        // Must be done before optimizations.
        ConvertToChecked checkedConverter = new ConvertToChecked(this.getRexBuilder(), true);
        RelNode checked = checkedConverter.visit(relRoot.rel);
        relRoot = relRoot.withRel(checked);

        RelNode optimized = this.optimize(relRoot.rel, node.visible(), this.getRelBuilder());
        relRoot = relRoot.withRel(optimized);
        // The decorrelator can leave uses of a correlation variable that no node declares (CALCITE-8073)
        boolean invalidVariables = !CorrelateInvariantChecker.violations(optimized).isEmpty();
        // Invalid correlation variables, or a correlate that survives the optimizer, mean the
        // decorrelator has failed; converting the CTEs to local views often unblocks it.
        // Thrown before this compiler's state records anything about the view.
        if (allowCteRetry
                && CteToLocalViews.canHoist(cv)
                && (invalidVariables || CalciteToDBSPCompiler.hasUnimplementableCorrelate(optimized)))
            throw new CteToLocalViews.Retry();
        if (invalidVariables)
            throw CalciteToDBSPCompiler.decorrelateError(object);
        CreateViewStatement view = new CreateViewStatement(node,
                viewName, columns, cv, relRoot, emitFinal, props);
        // From Calcite's point of view we treat this view just as another table.
        boolean success = this.calciteCatalog.addTable(view, this.errorReporter);
        if (!success)
            return null;

        // If there is a corresponding DeclareViewStatement, validate the types
        if (this.declaredViews.containsKey(view.relationName)) {
            DeclareViewStatement dv = this.declaredViews.get(view.relationName);
            RelDataType viewType = view.getRowType();
            RelDataType declaredType = dv.getRowType();
            if (!canBeTriviallyCastTo(this.typeFactory, viewType, declaredType)) {
               this.errorReporter.reportError(view.getPosition(), "Type mismatch",
                        "Type inferred for view " + view.relationName.singleQuote() +
                        " is " + typeToColumns(view.relationName, viewType));
                this.errorReporter.reportError(dv.getPosition(), "Type mismatch",
                        "does not match the declared type " +
                                typeToColumns(view.relationName, declaredType) + ":",
                        true);
            }
        }

        this.definedViews.add(view.relationName);
        return view;
    }

    RelBuilder getRelBuilder() {
        return this.relBuilder;
    }

    /** Convert a type to a SQL signature that resembles a TABLE declaration */
    public static String typeToColumns(ProgramIdentifier view, RelDataType type) {
        StringBuilder builder = new StringBuilder();
        builder.append(view).append("(");
        toSql(type, builder, true);
        builder.append(")");
        return builder.toString();
    }

    /** Compile a SQL statement.
     * @param node         Compiled version of the SQL statement.
     * @param sources      Contents of the source files, for error reporting. */
    @Nullable
    public RelStatement compile(ParsedStatement node, SourceFileContents sources) {
        if (node.visible())
            Logger.INSTANCE.belowLevel(this, 3)
                .append("Compiling ")
                .appendSupplier(node::toString)
                .newline();
        SqlKind kind = node.statement().getKind();
        switch (kind) {
            case CREATE_INDEX:
                return this.compileCreateIndex(node);
            case CREATE_VIEW:
                // Invoked recursively when synthesizing code, e.g., for validating lateness
                return this.compileCreateView(node, new HashMap<>(), sources);
            case DROP_TABLE:
                return this.compileDropTable(node);
            case CREATE_TABLE:
                return this.compileCreateTable(node, sources);
            case INSERT:
                return this.compileInsert(node);
            case DELETE:
                // We expect this to be a REMOVE statement
                if (node.statement() instanceof SqlRemove)
                    return this.compileRemove(node);
                break;
            case WITH:
            case ORDER_BY:
            case SELECT:
                throw new UnsupportedException(
                        "Raw 'SELECT' statements are not supported; did you forget to CREATE VIEW?",
                        CalciteObject.create(node));
            case OTHER:
                if (node.statement() instanceof SqlDeclareView)
                    return this.compileDeclareView(node);
                else if (node.statement() instanceof SqlCreateAggregate)
                    // Already handled elsewhere
                    return null;
                break;
            case SET_OPTION:
                return this.compileSetOption(node);
            default:
                break;
        }
        throw new UnimplementedException("SQL statement not yet implemented", CalciteObject.create(node));
    }

    @Nullable
    private DeclareViewStatement compileDeclareView(ParsedStatement node) {
        SqlDeclareView cv = (SqlDeclareView) node.statement();
        List<RelColumnMetadata> columns = new ArrayList<>();
        int index = 0;
        for (SqlNode n: cv.columns) {
            SqlViewColumnDeclaration cd = (SqlViewColumnDeclaration) n;
            String name = cd.name.getSimple();
            RelDataType type = this.specToRel(cd.dataType, false);
            RelDataTypeField field = new RelDataTypeFieldImpl(name, index++, type);
            var meta = new RelColumnMetadata(CalciteObject.create(n), field, false,
                    Utilities.identifierIsQuoted(cd.name), null, null, null);
            columns.add(meta);
        }
        var result = new DeclareViewStatement(node, ProgramIdentifier.fromSqlId(cv.name), columns);
        boolean success = this.calciteCatalog.addTable(result, this.errorReporter);
        if (!success)
            return null;
        Utilities.putNew(this.declaredViews, result.relationName, result);
        return result;
    }

    private TableModifyStatement compileRemove(ParsedStatement node) {
        SqlRemove remove = (SqlRemove) node.statement();
        SqlNode table = remove.getTargetTable();
        if (!(table instanceof SqlIdentifier id))
            throw new UnimplementedException("REMOVE not supported for " + table, CalciteObject.create(table));
        TableModifyStatement stat = new TableModifyStatement(
                node, false, ProgramIdentifier.fromSqlId(id), remove.getSource());
        RelRoot values = this.sqlToRel(stat.data);
        values = values.withRel(this.optimize(values.rel, true, this.getRelBuilder()));
        stat.setTranslation(values.rel);
        return stat;
    }

    private TableModifyStatement compileInsert(ParsedStatement node) {
        SqlInsert insert = (SqlInsert) node.statement();
        SqlNode table = insert.getTargetTable();
        if (!(table instanceof SqlIdentifier id))
            throw new UnimplementedException("INSERT not supported for " + table, CalciteObject.create(table));
        TableModifyStatement stat = new TableModifyStatement(node, true, ProgramIdentifier.fromSqlId(id), insert.getSource());
        RelRoot values = this.sqlToRel(stat.data);
        values = values.withRel(this.optimize(values.rel, true, this.getRelBuilder()));
        stat.setTranslation(values.rel);
        return stat;
    }

    private SetOptionStatement compileSetOption(ParsedStatement node) {
        SqlSetOption set = (SqlSetOption) node.statement();
        SqlNode variable = set.name();
        if (!(variable instanceof SqlIdentifier id))
            throw new UnimplementedException("SET not supported for " + variable, CalciteObject.create(variable));
        SqlNode value = set.getValue();
        try {
            this.errorReporter.setErrorContext(new SourcePositionRange(node.statement().getParserPosition()));
            if (value instanceof SqlIdentifier valueId) {
                if (id.isSimple()) {
                    String name = Objects.requireNonNull(valueId.getSimple());
                    if (name.equalsIgnoreCase("on"))
                        value = SqlLiteral.createBoolean(true, value.getParserPosition());
                    else if (name.equalsIgnoreCase("off"))
                        value = SqlLiteral.createBoolean(false, value.getParserPosition());
                }
            }
            Utilities.enforce(value != null);
            RexNode expression = this.getConverter().convertExpression(value);
            this.errorReporter.setErrorContext(SourcePositionRange.INVALID);
            return new SetOptionStatement(node, ProgramIdentifier.fromSqlId(id), expression);
        } catch (Throwable ex) {
            throw new CompilationError(ex.getMessage());
        }
    }

    @Nullable
    public CreateTypeStatement compileCreateType(ParsedStatement node) {
        SqlCreateType ct = (SqlCreateType) node.statement();
        CalciteObject object = CalciteObject.create(node);
        if (ct.ifNotExists)
            throw new UnsupportedException("IF NOT EXISTS not supported for CREATE TYPE", object);
        if (ct.getReplace())
            throw new UnsupportedException("REPLACE not supported for CREATE TYPE", object);
        RelProtoDataType proto = typeFactory -> {
            if (ct.dataType != null) {
                return this.specToRel(ct.dataType, false);
            } else {
                ProgramIdentifier name = ProgramIdentifier.fromSqlId(ct.name);
                if (SqlToRelCompiler.this.udt.containsKey(name))
                    return SqlToRelCompiler.this.udt.get(name);
                final RelDataTypeFactory.Builder builder = typeFactory.builder();
                for (SqlNode def : Objects.requireNonNull(ct.attributeDefs)) {
                    final SqlAttributeDefinition attributeDef =
                            (SqlAttributeDefinition) def;
                    final SqlDataTypeSpec typeSpec = attributeDef.dataType;
                    RelDataType type = this.specToRel(typeSpec, false);
                    if (typeSpec.getNullable() != null && typeSpec.getNullable()) {
                        // This is tricky, because it is not using the typeFactory that is
                        // the lambda argument above, but hopefully it should be the same
                        Utilities.enforce(typeFactory == this.typeFactory);
                        type = this.createNullableType(type);
                    }
                    builder.add(attributeDef.name.getSimple(), type);
                }
                RelDataType result = builder.build();
                Utilities.putNew(SqlToRelCompiler.this.udt, name, result);
                return result;
            }
        };
        ProgramIdentifier typeName = ProgramIdentifier.fromSqlId(ct.name);
        UsedDeclarations.Declaration declaration = this.usedDeclarations.start(
                UsedDeclarations.DeclarationKind.TYPE, ct.name);
        RelDataType relDataType = proto.apply(this.typeFactory);
        TypeCompiler.checkRowFields(relDataType, this.getPositionRange(ct));
        this.usedDeclarations.end();
        // Calcite applies the proto to resolve the type name in a query
        this.rootSchema.add(typeName.name(), factory -> {
            this.usedDeclarations.useType(typeName);
            return proto.apply(factory);
        });
        CreateTypeStatement result = new CreateTypeStatement(node, ct, typeName, relDataType);
        boolean success = this.calciteCatalog.addType(typeName, this.errorReporter, result);
        if (!success)
            return null;
        this.usedDeclarations.defineType(declaration);
        return result;
    }
}
