package org.dbsp.sqlCompiler.compiler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.dbsp.sqlCompiler.compiler.backend.ToJsonInnerVisitor;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.backend.ToSqlVisitor;
import org.dbsp.sqlCompiler.compiler.errors.SourcePositionRange;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.ProgramIdentifier;
import org.dbsp.sqlCompiler.compiler.frontend.statements.DeclareViewStatement;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPIntLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPNullLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStringLiteral;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeVariant;
import org.dbsp.util.IJson;
import org.dbsp.util.Linq;
import org.dbsp.util.Utf8String;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.HashSet;
import java.util.Set;

/** Represents metadata about the compiled program.
 * Contains a description of all input tables and all views,
 * and the values of all variables set by SQL SET statements. */
public class ProgramMetadata implements IJson {
    final LinkedHashMap<ProgramIdentifier, ProgramSchema> inputTables;
    final LinkedHashMap<ProgramIdentifier, ProgramSchema> outputViews;
    /** The variables created by SET statements with their values. */
    final LinkedHashMap<String, DBSPExpression> variables;
    /** Maps each variable to the position of the SET statement that gave it its value. */
    final LinkedHashMap<String, SourcePositionRange> positions;

    public ProgramMetadata() {
        this.inputTables = new LinkedHashMap<>();
        this.outputViews = new LinkedHashMap<>();
        this.variables = new LinkedHashMap<>();
        this.positions = new LinkedHashMap<>();
        DBSPTypeVariant.useLegacyRepresentation(false);
    }

    private static String canonicalVariableName(String variable) {
        return variable.toLowerCase(Locale.ENGLISH);
    }

    static final Set<String> reserved = Set.of(
            DBSPCompiler.WARNINGS_ARE_ERRORS.toLowerCase(Locale.ENGLISH),
            ProgramMetadata.AVOID_STAR_JOINS.toLowerCase(Locale.ENGLISH),
            ProgramMetadata.DISABLE_OPTIMIZATIONS.toLowerCase(Locale.ENGLISH),
            ProgramMetadata.ENFORCE_POSITIVE_INPUTS.toLowerCase(Locale.ENGLISH),
            ProgramMetadata.LAZY_UPSERT.toLowerCase(Locale.ENGLISH),
            ProgramMetadata.USE_FLAT_VARIANT.toLowerCase(Locale.ENGLISH),
            ProgramMetadata.WINDOW_SHARING_THRESHOLD.toLowerCase(Locale.ENGLISH)
    );

    private boolean known(String variable) {
        if (reserved.contains(variable))
            return true;
        return variable.startsWith("feldera_ignore_warning_");
    }

    public void set(String variable, DBSPExpression value,
                    SourcePositionRange range, DBSPCompiler compiler) {
        variable = canonicalVariableName(variable);
        if (this.variables.containsKey(variable)) {
            DBSPExpression expression = this.variables.get(variable);
            String str = ToSqlVisitor.convert(compiler, expression);
            compiler.reportWarning(range,
                    "Overwriting value", "Variable " + Utilities.singleQuote(variable) +
                            " is already set to " + str);
        }
        if (!this.known(variable)) {
            compiler.reportWarning(range,
                    "Unknown setting", "Variable " + Utilities.singleQuote(variable) +
                            " does not control any known settings");
        }
        if (variable.equals(WINDOW_SHARING_THRESHOLD.toLowerCase(Locale.ENGLISH))) {
            Integer v = asInt(value);
            if (v == null || v < 0)
                compiler.reportWarning(range, "Invalid setting",
                    "Variable " + Utilities.singleQuote(variable) + " must be a positive integer; "
                            + ToSqlVisitor.convert(compiler, value) + " is ignored");
        }
        if (variable.equals(DISABLE_OPTIMIZATIONS.toLowerCase(Locale.ENGLISH)) &&
                (!value.is(DBSPStringLiteral.class) || value.to(DBSPStringLiteral.class).value == null)) {
            compiler.reportWarning(range, "Invalid setting",
                    "Variable " + Utilities.singleQuote(variable) +
                            " must be a string with a comma-separated list of optimization names; "
                            + ToSqlVisitor.convert(compiler, value) + " is ignored");
        }
        this.variables.put(variable, value);
        this.positions.put(variable, range);
        // The representation must be fixed before any expression of the program
        // is compiled to Rust names; SET statements precede other statements,
        // so updating it here is early enough.
        if (variable.equals(USE_FLAT_VARIANT.toLowerCase(Locale.ENGLISH)))
            DBSPTypeVariant.useLegacyRepresentation(!this.useFlatVariant());
    }

    public boolean hasValue(String variable) {
        variable = canonicalVariableName(variable);
        return this.variables.containsKey(variable);
    }

    /** Settings belong to the internal replay envelope, not the public schema or
     * persistent-id preimage. Keep values and their declaration positions together. */
    public void writeSettings(ToJsonInnerVisitor visitor) {
        visitor.stream.beginArray();
        for (var entry: this.variables.entrySet()) {
            visitor.stream.beginObject().label("name").append(entry.getKey()).label("value");
            entry.getValue().accept(visitor);
            visitor.stream.label("position");
            IJson.toJsonStream(this.positions.get(entry.getKey()).asJson(), visitor.stream);
            visitor.stream.endObject();
        }
        visitor.stream.endArray();
    }

    /** Restore final SET values without repeating front-end warnings. The envelope
     * carries those warnings separately; the optimizer still reports its own. */
    public void readSettings(JsonNode settings, JsonDecoder decoder) {
        if (!settings.isArray() || !this.variables.isEmpty())
            throw new IllegalArgumentException("Settings must be an array loaded into fresh metadata");
        for (JsonNode entry: settings) {
            String name = Utilities.getStringProperty(entry, "name");
            if (!name.equals(canonicalVariableName(name)) || this.variables.containsKey(name))
                throw new IllegalArgumentException("Duplicate or noncanonical setting " + name);
            DBSPExpression value = decoder.decodeInner(Utilities.getProperty(entry, "value"), DBSPExpression.class);
            SourcePositionRange position = SourcePositionRange.fromJson(Utilities.getProperty(entry, "position"));
            this.variables.put(name, value);
            this.positions.put(name, position);
        }
        DBSPTypeVariant.useLegacyRepresentation(!this.useFlatVariant());
    }

    /** The position of the SET statement that gave {@code variable} its value.
     * The variable must have a value. */
    public SourcePositionRange getPosition(String variable) {
        return Utilities.getExists(this.positions, canonicalVariableName(variable));
    }

    /** Return true if the value of the supplied variable is falsy
     * (OFF, false, NULL, or zero).  The variable must have a value. */
    public boolean isFalsy(String variable) {
        variable = canonicalVariableName(variable);
        DBSPExpression expression = Utilities.getExists(this.variables, variable);
        if (expression.is(DBSPIntLiteral.class)) {
            BigInteger value = expression.to(DBSPIntLiteral.class).getValue();
            if (value == null) return true;
            return value.equals(BigInteger.ZERO);
        } else if (expression.is(DBSPBoolLiteral.class)) {
            Boolean value = expression.to(DBSPBoolLiteral.class).value;
            if (value == null) return true;
            return !value;
        } else if (expression.is(DBSPStringLiteral.class)) {
            // Quoted SET values: 'off', 'false', and '0' disable a feature,
            // matching the unquoted keywords.
            Utf8String text = expression.to(DBSPStringLiteral.class).value;
            if (text == null) return true;
            String value = text.toJavaString();
            return value.equalsIgnoreCase("off") || value.equalsIgnoreCase("false")
                    || value.equals("0") || value.isEmpty();
        } else {
            return expression.is(DBSPNullLiteral.class);
        }
    }

    /** The value of  `expression` as an integer, or null if it's not an integer. */
    @Nullable
    static Integer asInt(DBSPExpression expression) {
        if (expression.is(DBSPIntLiteral.class)) {
            BigInteger value = expression.to(DBSPIntLiteral.class).getValue();
            try {
                return value == null ? null : value.intValueExact();
            } catch (ArithmeticException ignored) {
                return null;
            }
        }
        if (expression.is(DBSPStringLiteral.class)) {
            Utf8String value = expression.to(DBSPStringLiteral.class).value;
            return value == null ? null : value.asInt();
        }
        return null;
    }

    /** The integer value of `variable`, or `defaultValue` if it has none. */
    public int intValue(String variable, int defaultValue) {
        if (!this.hasValue(variable))
            return defaultValue;
        Integer value = asInt(Utilities.getExists(this.variables, canonicalVariableName(variable)));
        return value == null ? defaultValue : value;
    }

    /** True if a feature is set explicitly to 'true'. */
    public boolean isExplicitlyOn(String variable) {
        if (!this.hasValue(variable))
            return false;
        return !this.isFalsy(variable);
    }

    /** True if a feature is set explicitly to 'false' */
    public boolean isExplicitlyOff(String variable) {
        if (!this.hasValue(variable))
            return false;
        return this.isFalsy(variable);
    }

    public static final String AVOID_STAR_JOINS = "FELDERA_AVOID_STAR_JOINS";
    /** A comma-separated list of the optimization passes that the compiler skips. */
    public static final String DISABLE_OPTIMIZATIONS = "FELDERA_DISABLE_OPTIMIZATIONS";
    /** When set to {@code true}, inserts a weight-validation check after every
     * input table that has no primary key. */
    public static final String ENFORCE_POSITIVE_INPUTS = "ENFORCE_POSITIVE_INPUTS";
    /** When set to {@code true}, every table with a primary key and no LATENESS column takes
     * the lazy input map, which rejects partial updates, instead of the eager input map, which
     * applies each record as it arrives and accepts partial updates.  Off by default. */
    public static final String LAZY_UPSERT = "FELDERA_LAZY_UPSERT";
    /** VARIANT columns use the flat-buffer {@code FlatVariant} runtime type,
     * which is the default; setting this to {@code false} selects the enum
     * {@code Variant} instead. */
    public static final String USE_FLAT_VARIANT = "FELDERA_FLAT_VARIANT";
    /** How many temporal filters need to share an input to for sharing an integral. */
    public static final String WINDOW_SHARING_THRESHOLD = "FELDERA_WINDOW_SHARING_THRESHOLD";

    /** A group of temporal filters must be larger than this before their windows share an
     * input, unless {@link #WINDOW_SHARING_THRESHOLD} says otherwise. */
    public static final int DEFAULT_WINDOW_SHARING_THRESHOLD = 10;

    public int windowSharingThreshold() {
        return this.intValue(WINDOW_SHARING_THRESHOLD, DEFAULT_WINDOW_SHARING_THRESHOLD);
    }

    /** True when no windows should share an input. */
    public boolean windowSharingDisabled() {
        return this.windowSharingThreshold() == 0;
    }

    public boolean noStarJoins() {
        return this.isExplicitlyOn(AVOID_STAR_JOINS);
    }

    /** The names in the list of {@link #DISABLE_OPTIMIZATIONS}, empty if the program
     * does not set it to a string. */
    public List<String> disabledOptimizations() {
        if (!this.hasValue(DISABLE_OPTIMIZATIONS))
            return List.of();
        DBSPExpression expression = Utilities.getExists(this.variables, canonicalVariableName(DISABLE_OPTIMIZATIONS));
        if (!expression.is(DBSPStringLiteral.class))
            return List.of();
        Utf8String value = expression.to(DBSPStringLiteral.class).value;
        if (value == null)
            return List.of();
        List<String> names = Linq.map(Arrays.asList(value.toJavaString().split(",")), String::trim);
        return Linq.where(names, name -> !name.isEmpty());
    }

    /** Returns {@code true} if VARIANT values use the flat-buffer
     * {@code FlatVariant} runtime type, which is the default.  Programs opt
     * out of it with {@code SET feldera_flat_variant = 'off'}. */
    public boolean useFlatVariant() {
        return !this.isExplicitlyOff(USE_FLAT_VARIANT);
    }

    /** Returns {@code true} if weight validation should be inserted after
     * inputs without a primary key. */
    public boolean enforcePositiveInputs() {
        return this.isExplicitlyOn(ENFORCE_POSITIVE_INPUTS);
    }

    /** Returns {@code true} if the program sets {@link #LAZY_UPSERT} to a true value,
     * which lets tables with a primary key take the lazy input map. */
    public boolean lazyUpsert() {
        return this.isExplicitlyOn(LAZY_UPSERT);
    }

    /** True if a feature is not set or set to 'false' */
    public boolean isOffOrMissing(String variable) {
        if (!this.hasValue(variable))
            return true;
        return this.isFalsy(variable);
    }

    /** The program's schema: its input tables and output views. */
    public ObjectNode asJson() {
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        ArrayNode inputs = mapper.createArrayNode();
        for (ProgramSchema input: this.inputTables.values()) {
            if (input.is(DeclareViewStatement.class))
                continue;
            // The fields of nested ROW types carry their case sensitivity, as in the catalog
            // of a compiled program
            inputs.add(input.asJson(true));
        }
        ArrayNode outputs = mapper.createArrayNode();
        for (ProgramSchema output: this.outputViews.values())
            outputs.add(output.asJson(true));
        ObjectNode ios = mapper.createObjectNode();
        ios.set("inputs", inputs);
        ios.set("outputs", outputs);
        return ios;
    }

    public ProgramSchema getTableDescription(ProgramIdentifier name) {
        return Utilities.getExists(this.inputTables, name);
    }

    public boolean hasTable(ProgramIdentifier name) {
        return this.inputTables.containsKey(name);
    }

    public boolean hasView(ProgramIdentifier name) {
        return this.outputViews.containsKey(name);
    }

    public ProgramSchema getViewDescription(ProgramIdentifier name) {
        return Utilities.getExists(this.outputViews, name);
    }

    public void addTable(ProgramSchema description) {
        this.inputTables.put(description.getName(), description);
    }

    public boolean removeTable(ProgramIdentifier name) {
        ProgramSchema removed = this.inputTables.remove(name);
        return removed != null;
    }

    public void addView(ProgramSchema description) {
        this.outputViews.put(description.getName(), description);
    }

    public static ProgramMetadata fromJson(JsonNode node) {
        ProgramMetadata result = new ProgramMetadata();
        result.readSchema(node);
        return result;
    }

    /** Load schemas into a fresh compilation, retaining independently restored SET state. */
    public void readSchema(JsonNode node) {
        if (!this.inputTables.isEmpty() || !this.outputViews.isEmpty())
            throw new IllegalArgumentException("Schema replay requires fresh metadata");
        if (!node.path("inputs").isArray() || !node.path("outputs").isArray())
            throw new IllegalArgumentException("Program metadata requires input and output arrays");
        var it = Utilities.getProperty(node, "inputs").elements();
        while (it.hasNext()) {
            JsonNode tbl = it.next();
            ProgramSchema sch = new JsonProgramSchema(tbl);
            Utilities.putNew(this.inputTables, sch.getName(), sch);
        }
        it = Utilities.getProperty(node, "outputs").elements();
        while (it.hasNext()) {
            JsonNode tbl = it.next();
            ProgramSchema sch = new JsonProgramSchema(tbl);
            Utilities.putNew(this.outputViews, sch.getName(), sch);
        }
    }

    @Override
    public void asJson(ToJsonInnerVisitor visitor) {
        IJson.toJsonStream(this.asJson(), visitor.stream);
    }

    /** Find all the preprocessors mentioned in all connectors */
    public Set<String> getPreprocessors() {
        Set<String> result = new HashSet<>();
        for (var meta: this.inputTables.values()) {
            meta.collectPreprocessors(result);
        }
        return result;
    }

    /** Find all the postprocessors mentioned in all connectors */
    public Set<String> getPostprocessors() {
        Set<String> result = new HashSet<>();
        for (var meta: this.outputViews.values()) {
            meta.collectPostprocessors(result);
        }
        return result;
    }
}
