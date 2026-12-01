package org.dbsp.sqlCompiler.ir.expression;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;

/** This enum encodes the various opcodes for unary and
 * binary operations used in the IR of the SQL compiler. */
public enum DBSPOpcode {
    // Unary operations
    WRAP_BOOL("wrap_bool", false),
    NEG("-", false),
    UNARY_PLUS("+", false),
    NOT("!", false),
    // Indicator(x) = if x == null { 0 } else { 1 }
    INDICATOR("indicator", false),
    IS_FALSE("is_false", false),
    IS_TRUE("is_true", false),
    IS_NOT_TRUE("is_not_true", false),
    IS_NOT_FALSE("is_not_false", false),
    TYPEDBOX("TypedBox::new", false),
    // Lossless conversion between decimal and integer, used for range aggregates
    DECIMAL_TO_INTEGER("decimal_to_integer", false),
    INTEGER_TO_DECIMAL("integer_to_decimal", false),
    // Lossless, order-preserving conversion between short interval and INTEGER, used for range aggregates
    SHORT_INTERVAL_TO_INTEGER("short_interval_to_integer", false),
    INTEGER_TO_SHORT_INTERVAL("integer_to_short_interval", false),
    // Lossless, order-preserving conversion between long interval and INTEGER, used for range aggregates
    LONG_INTERVAL_TO_INTEGER("long_interval_to_integer", false),
    INTEGER_TO_LONG_INTERVAL("integer_to_long_interval", false),
    // Lossless, order-preserving conversion between UUID and INTEGER, used for range aggregates
    UUID_TO_INTEGER("uuid_to_u128", false),
    INTEGER_TO_UUID("u128_to_uuid", false),
    // Lossless, order-preserving conversion between Bool and INTEGER, used for range aggregates
    BOOL_TO_INTEGER("bool_to_i8", false),
    INTEGER_TO_BOOL("i8_to_bool", false),
    // Lossless, order-preserving conversion between BINARY(N) and INTEGER, used for range aggregates
    BINARY_TO_U64("bytes_to_u64", false),
    U64_TO_BINARY("u64_to_bytes", false), // This is a binary expression
    BINARY_TO_U128("bytes_to_u128", false),
    U128_TO_BINARY("u128_to_bytes", false), // This is a binary expression

    // Binary operations
    ADD("+", false),
    SUB("-", false),
    MUL("*", false),
    DIV("/", false),
    // DIV_NULL is like DIV, but returns NULL for a 0 denominator
    DIV_NULL("div_null", false),
    DIV_INTERVAL_NULL("div_interval_null", false),
    // Saturating forms of ADD, SUB, MUL and DIV, for non-nullable operands: a result above the
    // range of the type is the maximum value of the type, and a result below it is the minimum
    ADD_SATURATING("plus_saturating", false),
    SUB_SATURATING("minus_saturating", false),
    MUL_SATURATING("times_saturating", false),
    DIV_SATURATING("div_saturating", false),
    MOD("%", false),
    EQ("==", false),
    NEQ("!=", false),
    LT("<", false),
    GT(">", false),
    LTE("<=", false),
    GTE(">=", false),
    // Lazy: the right operand is evaluated only when the left operand is not FALSE
    AND("&&", false),
    BW_AND("&", false),
    MUL_WEIGHT("mul_weight", false),
    // Lazy: the right operand is evaluated only when the left operand is not TRUE
    OR("||", false),
    BW_OR("|", false), // bitwise or
    XOR("^", false),
    MAX("max", false),
    MIN("min", false),
    MAX_IGNORE_NULLS("max_ignore_nulls", false),
    MIN_IGNORE_NULLS("min_ignore_nulls", false),
    MAX_NULL_WINS("max_null_wins", false),
    CONCAT("||", false),
    IS_DISTINCT("is_distinct", false),
    // Lazy: the right operand is evaluated only when the left operand is NULL.
    // Both operands and the result are nullable and have the same type.
    COALESCE("coalesce", false),
    SQL_INDEX("index", false),
    SAFE_RUST_INDEX("safe_index", false),
    MAP_INDEX("map_index", false),
    // map index in a variant value
    VARIANT_INDEX("indexV", false),
    RUST_INDEX("[]", false),
    // Interval-based operations
    MUL_INTERVAL("*", false),
    DIV_INTERVAL("/", false),
    // Saturating forms of MUL_INTERVAL and DIV_INTERVAL, for non-nullable operands
    MUL_INTERVAL_SATURATING("times_saturating", false),
    DIV_INTERVAL_SATURATING("div_saturating", false),

    // Aggregate operations.  These operations
    // handle NULL values differently from standard
    // arithmetic operations, following SQL semantics.
    AGG_AND("agg_and", true),
    AGG_OR("agg_or", true),
    // Operation which combines an accumulator and a *weighted* value
    AGG_XOR("agg_xor", true),
    AGG_MAX("agg_max", true),
    AGG_MIN("agg_min", true),
    // Similar to agg_max, but takes a raw tuple with 2 arguments and only ignores NULLs in the first field.
    AGG_MAX1("agg_max1", true),
    AGG_MIN1("agg_min1", true),
    // Operation which combines an accumulator and a *weighted* value
    AGG_ADD("agg_plus", true),
    // Operation which combines an accumulator and a *weighted* value; accumulator and result are never nullable
    AGG_ADD_NON_NULL("agg_plus_non_null", true),
    // > used in aggregation, for computing ARG_MAX.
    // NULL compares in a special way, since it means "uninitialized"
    AGG_GTE("agg_gte", true),
    AGG_LTE("agg_lte", true),
    // Yet another way to compare, used in controlled filters after a waterline
    // The left argument is the data compared, the right argument is the current waterline
    // A NULL on either side returns true.
    // Otherwise, this returns left >= right.
    CONTROLLED_FILTER_GTE("cf_compare_gte", true),
    // Higher order operation: apply a function to every element of an array
    // Only used to implement casts on arrays, which recursively cast elements
    ARRAY_CONVERT("array_map", false),
    // Same as ARRAY_CONVERT, except the function applied returns SqlResult, and
    // the map function returns None in case any partial result is Error.
    ARRAY_CONVERT_SAFE("array_map_safe", false),
    // Apply a function to every key-value element of a map
    // Only used to implement casts on maps, which recursively cast keys and values
    MAP_CONVERT("map_map", false),
    // Same as MAP_CONVERT, except the function applied returns SqlResult, and
    // the map function returns None in case any partial result is Error.
    MAP_CONVERT_SAFE("map_map_safe", false);

    private final String text;
    public final boolean isAggregate;

    DBSPOpcode(String text, boolean isAggregate) {
        this.text = text;
        this.isAggregate = isAggregate;
    }

    @Override
    public String toString() {
        return this.text;
    }

    public boolean isComparison() {
        // Some things like AGG_GTE are not listed as comparisons, since
        // their return type follows different rules.
        // IS_DISTINCT is a comparison whose result is never NULL.
        return this.equals(LT) || this.equals(GT) || this.equals(LTE)
                || this.equals(GTE) || this.equals(EQ) || this.equals(NEQ)
                || this.equals(IS_DISTINCT);
    }

    /** True when applied to any null value the operator produces null.
     * A conservative approximation: always safe to say "false" */
    public boolean isStrict() {
        return switch (this) {
            case WRAP_BOOL, MAP_CONVERT, ARRAY_CONVERT, CONTROLLED_FILTER_GTE, AGG_LTE, AGG_GTE, AGG_ADD, AGG_MIN,
                 AGG_MAX, AGG_XOR, AGG_OR, AGG_AND, IS_DISTINCT, CONCAT, MIN, MAX, OR, AND, IS_NOT_FALSE, IS_NOT_TRUE,
                 AGG_MAX1, AGG_MIN1, INDICATOR, COALESCE, MAX_IGNORE_NULLS, MIN_IGNORE_NULLS, AGG_ADD_NON_NULL,
                 ARRAY_CONVERT_SAFE, MAP_CONVERT_SAFE -> false;
            case NEG, DIV_INTERVAL, DIV_INTERVAL_NULL, MUL_INTERVAL, DECIMAL_TO_INTEGER, INTEGER_TO_DECIMAL,
                 SHORT_INTERVAL_TO_INTEGER, INTEGER_TO_SHORT_INTERVAL, INTEGER_TO_UUID, UUID_TO_INTEGER,
                 LONG_INTERVAL_TO_INTEGER, INTEGER_TO_LONG_INTERVAL, BINARY_TO_U64, U64_TO_BINARY,
                 BINARY_TO_U128, U128_TO_BINARY, BOOL_TO_INTEGER, INTEGER_TO_BOOL, RUST_INDEX, VARIANT_INDEX, MAP_INDEX,
                 SQL_INDEX, XOR, BW_OR, MUL_WEIGHT, BW_AND, GTE, LTE, GT, LT, NEQ, EQ, MOD, DIV_NULL, DIV, MUL, SUB,
                 ADD, TYPEDBOX, IS_TRUE, IS_FALSE, NOT, UNARY_PLUS, MAX_NULL_WINS, SAFE_RUST_INDEX,
                 ADD_SATURATING, SUB_SATURATING, MUL_SATURATING, DIV_SATURATING,
                 MUL_INTERVAL_SATURATING, DIV_INTERVAL_SATURATING -> true;
        };
    }

    /** The saturating form of this operation, or null if it has none. */
    @Nullable
    public DBSPOpcode saturating() {
        return switch (this) {
            case ADD -> ADD_SATURATING;
            case SUB -> SUB_SATURATING;
            case MUL -> MUL_SATURATING;
            case DIV -> DIV_SATURATING;
            case MUL_INTERVAL -> MUL_INTERVAL_SATURATING;
            case DIV_INTERVAL -> DIV_INTERVAL_SATURATING;
            default -> null;
        };
    }

    public static DBSPOpcode fromJson(JsonNode node) {
        return DBSPOpcode.valueOf(Utilities.getStringProperty(node, "opcode"));
    }
}
