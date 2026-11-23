package org.dbsp.sqlCompiler.ir.expression;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.errors.UnimplementedException;
import org.dbsp.sqlCompiler.compiler.visitors.inner.EquivalenceContext;
import org.dbsp.sqlCompiler.compiler.visitors.outer.LowerCircuitVisitor;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeFunction;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.ICollectionType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBaseType;
import org.dbsp.util.IIndentStream;
import org.dbsp.util.Linq;
import org.dbsp.util.Shuffle;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;

/**
 * Represents an expression of the form
 * |data| { data.field0.map(|e| {
 *    Tup::new(data.field1, data.field2, ..., postProcess1(Tup1(e)), postProcess2(Tup1(e)), ... )
 * } ) }
 * If 'withOrdinality' is true, the output also contains indexes (1-based) of the
 * elements in the collection, i.e.:
 * |data| { data.field0.enumerate().map(|e| {
 *   Tup::new(data.field1, data.field2, ..., postProcess1(e.1, cast(e.0+1)), postProcess2(e.1, cast(e.0+1)), ... )
 * } ) }
 * (The last +1 is because in SQL indexes are 1-based)
 * If there is no postProcess, the above becomes:
 * |data| { data.field0.enumerate().map(|e| {
 *  Tup::new(data.field1, data.field2, ..., e.1, cast(e.0+1))
 * } ) }
 *
 * If 'isOuter' is true, an empty or NULL collection produces one output row
 * whose element columns and ordinality are NULL (LEFT JOIN UNNEST);
 * an outer flatmap has no postProcess.
 *
 * <p>This is used within a flatmap operation.
 * - data is a "row"
 * - indexType is null if there is no ordinality, and is the
 *   type of the ORDINALITY column otherwise.
 * - field0 is a collection-typed field
 * - field1, field2, etc. are other fields that are being selected.
 * - e iterates over the elements of the data.field0 collection.
 * - postProcess are functions applied to e
 * This represents a closure including another closure.
 * The type of this expression is FunctionType.
 * The argument type is the type of data.
 * The result type is the output element type.
 */
public final class DBSPFlatmap extends DBSPExpression {
    /** Type of the input row. */
    public final DBSPTypeTuple inputRowType;
    /** A closure which, applied to 'data', produces the
     * collection that is being flatmapped. */
    public final DBSPClosureExpression collectionExpression;
    /** Fields of 'data' emitted in the output.
     * We represent them explicitly, so we can optimize them
     * when combining with a subsequent projection. */
    public final List<Integer> passthroughIndexes;
    /** A list of closure expressions that are applied to the unnest result
     * to produce some of the output fields (argument is either e, or (e, index)),
     * depending on ORDINALITY. */
    @Nullable
    public final List<DBSPClosureExpression> postProcess;
    /** The type of the index field, if the operator is invoked WITH ORDINALITY.
     * In this case every element of the collection is output together with its index.
     * If the index is not needed, this field is null.  This field is emitted in the
     * output last if there are no postProces functions. */
    @Nullable
    public final DBSPType ordinalityIndexType;
    /** If true, an empty or NULL collection produces one row whose element columns
     * and ordinality are NULL; if false, it produces no rows. */
    public final boolean isOuter;
    /** Shuffle to apply to elements in the produced tuple */
    public final Shuffle shuffle;
    public final DBSPTypeCode collectionKind;

    public DBSPFlatmap(CalciteObject node,
                       DBSPTypeTuple inputRowType,
                       DBSPClosureExpression collectionExpression,
                       List<Integer> passthroughIndexes,
                       @Nullable
                       List<DBSPClosureExpression> postProcess,
                       @Nullable DBSPType ordinalityIndexType,
                       boolean isOuter,
                       Shuffle shuffle) {
        super(node, computeFunctionType(inputRowType, collectionExpression, passthroughIndexes,
                postProcess, ordinalityIndexType, isOuter, shuffle));
        this.inputRowType = inputRowType;
        this.postProcess = postProcess;
        this.collectionExpression = collectionExpression;
        this.collectionKind = collectionExpression.getResultType().code;
        this.passthroughIndexes = passthroughIndexes;
        this.isOuter = isOuter;
        Utilities.enforce(this.collectionKind == DBSPTypeCode.ARRAY ||
                this.collectionKind == DBSPTypeCode.MAP);
        if (ordinalityIndexType != null && this.collectionKind == DBSPTypeCode.MAP) {
            throw new UnimplementedException("UNNEST with ORDINALITY not supported for MAP values", node);
        }
        Utilities.enforce(collectionExpression.parameters.length == 1);
        Utilities.enforce(collectionExpression.parameters[0].type.sameType(this.inputRowType.ref()),
                () -> "Collection expression expects " + collectionExpression.parameters[0].type
                + " but input element type is " + this.inputRowType.ref());
        DBSPTypeFunction flatmapFunctionType = this.type.to(DBSPTypeFunction.class);
        Utilities.enforce(flatmapFunctionType.resultType.is(DBSPTypeTuple.class));
        Utilities.enforce(flatmapFunctionType.parameterTypes.length == 1);
        Utilities.enforce(flatmapFunctionType.parameterTypes[0].deref().sameType(inputRowType));
        this.ordinalityIndexType = ordinalityIndexType;
        Utilities.enforce(this.ordinalityIndexType == null ||
                this.ordinalityIndexType.is(DBSPTypeBaseType.class));
        Utilities.enforce(!isOuter || this.ordinalityIndexType == null || this.ordinalityIndexType.mayBeNull,
                () -> "Outer flatmap with non-nullable ordinality " + this.ordinalityIndexType);
        Utilities.enforce(!isOuter || postProcess == null, () -> "Outer flatmap with postProcess");
        this.shuffle = shuffle;
    }

    /** Create a new DBSPFlatmap which is identical to this one in all respects except the final shuffle */
    public DBSPFlatmap withShuffle(Shuffle shuffle) {
        List<Integer> passthroughIndexes = new ArrayList<>();
        Set<Integer> removeFromShuffle = new HashSet<>();
        int shuffleIndex;

        // Remove the left passthrough indexes which are not used by the output shuffle
        for (shuffleIndex = 0; shuffleIndex < this.passthroughIndexes.size(); shuffleIndex++) {
            int li = this.passthroughIndexes.get(shuffleIndex);
            if (shuffle.emitsIndex(li))
                passthroughIndexes.add(li);
            else
                removeFromShuffle.add(shuffleIndex);
        }

        // Remove the postProcess functions which are not used by the output shuffle
        List<DBSPClosureExpression> postProcess = null;
        if (this.postProcess != null) {
            postProcess = new ArrayList<>();
            for (int i = 0;
                 shuffleIndex < this.passthroughIndexes.size() + this.postProcess.size();
                 shuffleIndex++, i++) {
                if (shuffle.emitsIndex(shuffleIndex)) {
                    postProcess.add(this.postProcess.get(i));
                } else {
                    removeFromShuffle.add(shuffleIndex);
                }
            }
        }

        // Compute the new shuffle which does not use the removed input fields
        var shuffle1 = shuffle.compress(removeFromShuffle);
        return new DBSPFlatmap(this.getNode(), this.inputRowType, this.collectionExpression,
                passthroughIndexes, postProcess, this.ordinalityIndexType, this.isOuter, shuffle1);
    }

    /** Types of the output columns before the shuffle: the passthrough fields,
     * followed by the postProcess results, or else by the element fields and the ordinality. */
    static List<DBSPType> unshuffledColumnTypes(
            DBSPTypeTuple inputRowType, DBSPClosureExpression collectionExpression,
            List<Integer> passthroughIndexes, @Nullable List<DBSPClosureExpression> postProcess,
            @Nullable DBSPType ordinalityIndexType, boolean isOuter) {
        // Follows the structure in LowerCircuitVisitor.rewriteFlatmap
        DBSPType iterable = collectionExpression.getResultType();
        DBSPType collectionElementType = iterable.to(ICollectionType.class).getElementType();
        DBSPTypeTupleBase tuple = collectionElementType.as(DBSPTypeTupleBase.class);

        List<DBSPType> resultColumns = new ArrayList<>();
        for (int i: passthroughIndexes)
            resultColumns.add(inputRowType.getFieldType(i));

        if (postProcess != null) {
            for (var clo: postProcess) {
                resultColumns.add(clo.getResultType());
            }
        } else {
            List<DBSPType> elementColumns = new ArrayList<>();
            if (tuple != null) {
                for (int i = 0; i < tuple.size(); i++)
                    elementColumns.add(tuple.getFieldExpressionType(i));
            } else {
                elementColumns.add(collectionElementType);
            }
            if (isOuter)
                elementColumns = Linq.map(elementColumns, t -> t.withMayBeNull(true));
            resultColumns.addAll(elementColumns);
            if (ordinalityIndexType != null) {
                resultColumns.add(ordinalityIndexType);
            }
        }
        return resultColumns;
    }

    /** Types of the output columns before the shuffle. */
    public List<DBSPType> unshuffledColumnTypes() {
        return unshuffledColumnTypes(this.inputRowType, this.collectionExpression, this.passthroughIndexes,
                this.postProcess, this.ordinalityIndexType, this.isOuter);
    }

    public void checkResultType(DBSPType computed) {
        var declared = this.getType().to(DBSPTypeFunction.class).resultType;
        Utilities.enforce(computed.sameType(declared),
                () -> "Flatmap result type " + declared + " does not match computed type " + computed);
    }

    /** Given the constructor arguments, compute the type of the Flatmap as a function */
    static DBSPTypeFunction computeFunctionType(
            DBSPTypeTuple inputRowType, DBSPClosureExpression collectionExpression,
            List<Integer> passthroughIndexes, @Nullable List<DBSPClosureExpression> postProcess,
            @Nullable DBSPType ordinalityIndexType, boolean isOuter, Shuffle shuffle) {
        List<DBSPType> resultColumns = unshuffledColumnTypes(inputRowType, collectionExpression,
                passthroughIndexes, postProcess, ordinalityIndexType, isOuter);
        resultColumns = shuffle.shuffle(resultColumns);
        return new DBSPTypeFunction(new DBSPTypeTuple(resultColumns), inputRowType.ref());
    }

    @Override
    public DBSPExpression deepCopy() {
        return new DBSPFlatmap(this.getNode(),
                this.inputRowType, this.collectionExpression,
                this.passthroughIndexes, this.postProcess,
                this.ordinalityIndexType, this.isOuter, this.shuffle);
    }

    @Override
    public boolean equivalent(EquivalenceContext context, DBSPExpression other) {
        DBSPFlatmap otherExpression = other.as(DBSPFlatmap.class);
        if (otherExpression == null)
            return false;
        return context.equivalent(this.collectionExpression, otherExpression.collectionExpression) &&
                Linq.same(this.passthroughIndexes, otherExpression.passthroughIndexes) &&
                this.isOuter == otherExpression.isOuter &&
                this.shuffle.equals(otherExpression.shuffle) &&
                this.type.sameType(other.getType()) &&
                new EquivalenceContext().equivalent(this.postProcess, otherExpression.postProcess);
    }

    @Override
    public void accept(InnerVisitor visitor) {
        VisitDecision decision = visitor.preorder(this);
        if (decision.stop()) return;
        visitor.push(this);
        visitor.property("inputRowType");
        this.inputRowType.accept(visitor);
        visitor.property("collectionExpression");
        this.collectionExpression.accept(visitor);
        if (this.ordinalityIndexType != null) {
            visitor.property("ordinalityIndexType");
            this.ordinalityIndexType.accept(visitor);
        }
        if (this.postProcess != null) {
            visitor.startArrayProperty("postProcess");
            int index = 0;
            for (DBSPClosureExpression proj: this.postProcess) {
                visitor.propertyIndex(index);
                index++;
                proj.accept(visitor);
            }
            visitor.endArrayProperty("postProcess");
        }
        visitor.property("type");
        this.type.accept(visitor);
        visitor.pop(this);
        visitor.postorder(this);
    }

    @Override
    public String toString() {
        DBSPExpression converted = LowerCircuitVisitor.rewriteFlatmap(this, null);
        return converted.toString();
    }

    @Override
    public boolean sameFields(IDBSPInnerNode other) {
        DBSPFlatmap o = other.as(DBSPFlatmap.class);
        if (o == null)
            return false;
        return this.inputRowType == o.inputRowType &&
                this.collectionExpression == o.collectionExpression &&
                Linq.same(this.passthroughIndexes, o.passthroughIndexes) &&
                Linq.same(this.postProcess, o.postProcess) &&
                this.ordinalityIndexType == o.ordinalityIndexType &&
                this.isOuter == o.isOuter &&
                this.shuffle == o.shuffle;
    }

    /** The type of the values in the collection */
    public DBSPType getCollectionElementType() {
        DBSPType iterable = this.collectionExpression.getResultType();
        return iterable.to(ICollectionType.class).getElementType();
    }

    @Override
    public IIndentStream toString(IIndentStream builder) {
        // This is a simplified version of what LowerCircuitVisitor.rewriteFlatmap does
        builder.append("|data| { ");
        DBSPVariablePath var = new DBSPVariablePath(
                "data", this.collectionExpression.parameters[0].getType());
        DBSPExpression array = this.collectionExpression.call(var);
        builder.append(array);
        if (this.ordinalityIndexType != null)
            builder.append(".enumerate()");

        DBSPType collectionElementType = this.getCollectionElementType();
        List<String> expressions = new ArrayList<>();
        for (int index: this.passthroughIndexes)
            expressions.add("data." + index);

        DBSPTypeTupleBase collectionAsTuple = collectionElementType.as(DBSPTypeTupleBase.class);
        int eSize = collectionAsTuple != null ? collectionAsTuple.size() : 1;
        String e0plus1 = "e+1";
        if (this.postProcess != null) {
            for (DBSPClosureExpression clo: this.postProcess) {
                List<String> fields;
                final String base;
                if (this.ordinalityIndexType != null)
                    base = "e.1";
                else {
                    base = "e";
                }
                if (collectionElementType.is(DBSPTypeTupleBase.class)) {
                    // apply closure to (e.1.0, e.1.1, ..., e.0+1)
                    fields = Linq.map(Linq.list(IntStream.range(0, eSize)), v -> base + "." + v);
                } else {
                    // apply closure to (e.1, e.0+1)
                    fields = Linq.list(base);
                }
                if (this.ordinalityIndexType != null)
                    fields.add(e0plus1);
                String argument = "(Tup" + fields.size() + "(" + String.join(", ", fields) + "))";
                expressions.add(clo.toString() + "(&" + argument + ")");
            }
        } else {
            if (this.ordinalityIndexType != null) {
                // e.1, as produced by the iterator
                if (collectionElementType.is(DBSPTypeTupleBase.class)) {
                    for (int i = 0; i < collectionElementType.to(DBSPTypeTupleBase.class).size(); i++)
                        expressions.add("e.1." + i);
                } else {
                    expressions.add("e.1");
                }
            } else if (collectionElementType.is(DBSPTypeTupleBase.class)) {
                // Calcite's UNNEST has a strange semantics:
                // If e is a tuple type, unpack its fields here
                DBSPTypeTupleBase tuple = collectionElementType.to(DBSPTypeTupleBase.class);
                for (int ei = 0; ei < tuple.size(); ei++)
                    expressions.add("e." + ei);
            } else {
                expressions.add("e");
            }
            if (this.ordinalityIndexType != null) {
                expressions.add(e0plus1);
            }
        }
        expressions = this.shuffle.shuffle(expressions);
        builder.append("map(|e| { ")
                .append(DBSPTypeCode.TUPLE.rustName)
                .append(expressions.size())
                .append("::new(")
                .join(", ", expressions)
                .append(")} )");
        if (this.isOuter)
            builder.append(".or_null_row()");
        return builder.append("}");
    }

    @SuppressWarnings("unused")
    public static DBSPFlatmap fromJson(JsonNode node, JsonDecoder decoder) {
        DBSPTypeTuple inputRowType = fromJsonInner(node, "inputRowType", decoder, DBSPTypeTuple.class);
        DBSPClosureExpression collectionExpression = fromJsonInner(node, "collectionExpression", decoder, DBSPClosureExpression.class);
        List<Integer> passthroughIndexes = Linq.list(Linq.map(
                        Utilities.getProperty(node, "passthroughIndexes").elements(),
                        JsonNode::asInt));
        // Read in the order accept(InnerVisitor) writes
        DBSPType ordinalityIndexType = null;
        if (node.has("ordinalityIndexType"))
            ordinalityIndexType = fromJsonInner(node, "ordinalityIndexType", decoder, DBSPType.class);
        List<DBSPClosureExpression> postProcess = null;
        if (node.has("postProcess"))
            postProcess = fromJsonInnerList(node, "postProcess", decoder, DBSPClosureExpression.class);
        // Written only when true
        boolean isOuter = node.has("isOuter") && Utilities.getBooleanProperty(node, "isOuter");
        Shuffle shuffle = decoder.decodeShuffle(node);
        return new DBSPFlatmap(CalciteObject.EMPTY, inputRowType,
                collectionExpression, passthroughIndexes, postProcess, ordinalityIndexType, isOuter, shuffle);
    }
}
