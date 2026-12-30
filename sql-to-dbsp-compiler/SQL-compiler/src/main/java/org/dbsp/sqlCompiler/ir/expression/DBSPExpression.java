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

package org.dbsp.sqlCompiler.ir.expression;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.compiler.AnalyzedSet;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.IConstructor;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.inner.BetaReduction;
import org.dbsp.sqlCompiler.compiler.visitors.inner.EquivalenceContext;
import org.dbsp.sqlCompiler.compiler.visitors.inner.FreshenParameters;
import org.dbsp.sqlCompiler.compiler.visitors.inner.RepeatedExpressions;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Simplify;
import org.dbsp.sqlCompiler.ir.DBSPNode;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.statement.DBSPExpressionStatement;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeAny;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRef;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBinary;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBool;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeString;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeResult;
import org.dbsp.sqlCompiler.ir.type.IHasType;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.CheckReturnValue;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Base class for all expressions */
public abstract class DBSPExpression
        extends DBSPNode
        implements IHasType, IDBSPInnerNode {
    public final DBSPType type;

    protected DBSPExpression(CalciteObject node, DBSPType type) {
        super(node);
        this.type = type;
    }

    @Override
    public boolean isExpression() {
        return true;
    }

    public boolean isCompileTimeConstant() {
        return this.is(IConstructor.class) &&
                this.to(IConstructor.class).isConstant();
    }

    /** Generates an expression that calls clone() on this. */
    public DBSPExpression applyClone() {
        Utilities.enforce(!this.type.is(DBSPTypeRef.class), () -> "Cloning a reference " + this);
        if (this.is(DBSPCloneExpression.class))
            return this;
        return new DBSPCloneExpression(this.getNode(), this);
    }

    @Override
    public DBSPType getType() {
        return this.type;
    }

    public DBSPDerefExpression deref() {
        return new DBSPDerefExpression(this);
    }

    public DBSPBorrowExpression borrow() {
        return new DBSPBorrowExpression(this);
    }

    /** {@code (&this.0, &this.1)}: the key and the value of an element of an indexed Z-set, as references */
    public DBSPRawTupleExpression createKVRefRawTuple() {
        return new DBSPRawTupleExpression(this.field(0).borrow(), this.field(1).borrow());
    }

    @CheckReturnValue
    public DBSPExpression wrapBoolIfNeeded() {
        DBSPType type = this.getType();
        if (type.mayBeNull) {
            return new DBSPUnaryExpression(
                    this.getNode(), type.withMayBeNull(false),
                    DBSPOpcode.WRAP_BOOL, this);
        }
        return this;
    }

    /** This expression without the WRAP_BOOL around it, if any. */
    public DBSPExpression stripWrapBool() {
        DBSPExpression result = this;
        while (result.is(DBSPUnaryExpression.class) &&
                result.to(DBSPUnaryExpression.class).opcode == DBSPOpcode.WRAP_BOOL)
            result = result.to(DBSPUnaryExpression.class).source;
        return result;
    }

    /** The operands of the top-level ANDs of this Boolean expression, as written.  A WRAP_BOOL
     * around the whole expression is removed first. */
    public List<DBSPExpression> conjuncts() {
        List<DBSPExpression> result = new ArrayList<>();
        this.stripWrapBool().collectConjuncts(result);
        return result;
    }

    private void collectConjuncts(List<DBSPExpression> result) {
        if (this.is(DBSPBinaryExpression.class) &&
                this.to(DBSPBinaryExpression.class).opcode == DBSPOpcode.AND) {
            this.to(DBSPBinaryExpression.class).left.collectConjuncts(result);
            this.to(DBSPBinaryExpression.class).right.collectConjuncts(result);
        } else {
            result.add(this);
        }
    }

    /** Unwrap a Rust 'Result' type */
    public DBSPExpression resultUnwrap() {
        DBSPType resultType;
        if (this.type.is(DBSPTypeAny.class)) {
            resultType = this.type;
        } else {
            DBSPTypeResult type = this.type.to(DBSPTypeResult.class);
            resultType = type.getTypeArg(0);
        }
        return new DBSPApplyMethodExpression(this.getNode(), "unwrap", resultType, this);
    }

    /** Unwrap an expression with a nullable type */
    public DBSPExpression unwrap(CalciteObject node, String message) {
        Utilities.enforce(this.type.mayBeNull, () -> "Unwrapping non-nullable type");
        return new DBSPUnwrapExpression(node, message, this).simplify();
    }

    public DBSPExpression neverFailsUnwrap(CalciteObject node) {
        return this.unwrap(node, "");
    }

    /** Unwrap an expression if the type is nullable
     * @param message Message to report if the unwrap fails. */
    public DBSPExpression unwrapIfNullable(CalciteObject node, String message) {
        if (!this.type.mayBeNull)
            return this;
        return this.unwrap(node, message);
    }

    public DBSPExpressionStatement toStatement() {
        return new DBSPExpressionStatement(this);
    }

    public DBSPExpression borrow(boolean mutable) {
        return new DBSPBorrowExpression(this, mutable);
    }

    public DBSPExpression field(int index) {
        return new DBSPFieldExpression(this, index).simplify();
    }

    public DBSPFieldExpression field(CalciteObject node, int index) {
        return new DBSPFieldExpression(node, this, index);
    }

    public DBSPExpression question() { return new DBSPQuestionExpression(this); }

    /** Addition between two expressions with the same type. */
    @CheckReturnValue
    public DBSPExpression add(DBSPExpression with) {
        return new DBSPBinaryExpression(this.getNode(), this.getType(), DBSPOpcode.ADD, this, with);
    }

    /** Multiply an expression with a weight; result has same type as this. */
    public DBSPExpression mulByWeight(DBSPExpression weight) {
        return new DBSPBinaryExpression(this.getNode(), this.getType(), DBSPOpcode.MUL_WEIGHT, this, weight);
    }

    /** Wrap a non-nullable expression into a Some() constructor. */
    public DBSPExpression some(CalciteObject node) {
        Utilities.enforce(!this.getType().mayBeNull, () -> "some() applied to a nullable expression");
        // Nullable tuple constructors and nullable literals are the only representations
        // of Some(Tup(...)) and Some(literal)
        DBSPLiteral literal = this.as(DBSPLiteral.class);
        if (literal != null && literal.hasNullableForm())
            return literal.getWithNullable(true);
        DBSPTupleExpression tuple = this.as(DBSPTupleExpression.class);
        if (tuple != null) {
            DBSPTypeTuple type = tuple.getTypeAsTuple().withMayBeNull(true).to(DBSPTypeTuple.class);
            return new DBSPTupleExpression(node, type, Objects.requireNonNull(tuple.fields));
        }
        return new DBSPSomeExpression(node, this);
    }

    /** Wrap a non-nullable expression into a Some() constructor. */
    public DBSPExpression some() {
        return this.some(this.getNode());
    }

    /** Apply some only if the expression is not nullable */
    public DBSPExpression someIfNeeded() {
        if (this.getType().mayBeNull)
            return this;
        return this.some();
    }

    public DBSPClosureExpression closure() {
        return new DBSPClosureExpression(this);
    }

    public DBSPClosureExpression closure(CalciteObject node, DBSPParameter... parameters) {
        return new DBSPClosureExpression(node, this, parameters);
    }

    public DBSPClosureExpression closure(DBSPParameter... parameters) {
        return new DBSPClosureExpression(this, parameters);
    }

    public DBSPClosureExpression closure(DBSPVariablePath... parameters) {
        return new DBSPClosureExpression(this,
                Linq.map(parameters, DBSPVariablePath::asParameter, DBSPParameter.class));
    }

    public DBSPClosureExpression closure(CalciteObject node, DBSPVariablePath... parameters) {
        return new DBSPClosureExpression(node, this,
                Linq.map(parameters, DBSPVariablePath::asParameter, DBSPParameter.class));
    }

    public DBSPExpression is_null() {
        if (!this.getType().mayBeNull)
            return new DBSPBoolLiteral(false);
        return new DBSPIsNullExpression(this.getNode(), this).simplify();
    }

    /** The exact same expression, using reference equality */
    public static boolean same(@Nullable DBSPExpression left, @Nullable DBSPExpression right) {
        if (left == null)
            return right == null;
        return left.equals(right);
    }

    public DBSPExpression call(DBSPExpression... arguments) {
        return new DBSPApplyExpression(this, arguments);
    }

    public DBSPExpression call(DBSPType resultType, DBSPExpression... arguments) {
        return new DBSPApplyExpression(this, resultType, arguments);
    }

    public DBSPExpression applyMethod(String method, DBSPType resultType, DBSPExpression... arguments) {
        return new DBSPApplyMethodExpression(method, resultType, this, arguments);
    }

    /** Cast an expression to its own type, but nullable */
    public DBSPExpression castToNullable() {
        if (this.getType().mayBeNull)
            return this;
        return this.cast(this.getNode(), this.getType().withMayBeNull(true), DBSPCastExpression.CastType.SqlUnsafe);
    }

    public DBSPExpression cast(CalciteObject node, DBSPType to, DBSPCastExpression.CastType safe) {
        DBSPType fromType = this.getType();
        if (fromType.sameType(to) && fromType.sameFieldNames(to)) {
            return this;
        }
        return new DBSPCastExpression(node, this, to, safe);
    }

    /** Insert a cast which may only change nullability */
    public DBSPExpression nullabilityCast(DBSPType to, DBSPCastExpression.CastType safe) {
        DBSPType sourceType = this.getType();
        // We also accept casts of the form CHAR(4) TO VARCHAR
        boolean stringToString = sourceType.is(DBSPTypeString.class) && to.is(DBSPTypeString.class);
        boolean binaryToBinary = sourceType.is(DBSPTypeBinary.class) && to.is(DBSPTypeBinary.class);
        Utilities.enforce(sourceType.sameTypeIgnoringNullability(to) ||
                stringToString || binaryToBinary,
                () -> "Cast from " + sourceType + " to " + to + " is not a nullability cast.");
        return this.cast(this.getNode(), to, safe);
    }

    public DBSPExpression applyCloneIfNeeded() {
        if (this.getType().hasCopy())
            return this;
        if (this.is(DBSPLiteral.class))
            return this;
        if (this.is(IConstructor.class))
            return this;
        if (this.is(DBSPIfExpression.class))
            return this;
        // A COALESCE produces a new value, and so does unwrapping it
        DBSPExpression produced = this.is(DBSPUnwrapExpression.class)
                ? this.to(DBSPUnwrapExpression.class).expression
                : this;
        if (produced.is(DBSPBinaryExpression.class) && produced.to(DBSPBinaryExpression.class).opcode == DBSPOpcode.COALESCE)
            return this;
        return this.applyClone();
    }

    public boolean hasSameType(DBSPExpression other) {
        return this.type.sameType(other.type);
    }

    /** Make a deep copy of this expression. */
    public abstract DBSPExpression deepCopy();

    public static @Nullable DBSPExpression nullableDeepCopy(@Nullable DBSPExpression expression) {
        if (expression == null)
            return null;
        return expression.deepCopy();
    }

    /** Attempt to simplify the current expression */
    @CheckReturnValue
    public DBSPExpression reduce(DBSPCompiler compiler) {
        BetaReduction beta = new BetaReduction(compiler);
        DBSPExpression reduced = beta.apply(this).to(DBSPExpression.class);
        Simplify simplify = new Simplify(compiler);
        for (int i = 0; i < 10; i++) {
            // normally this should be unbounded, but we bound it just to be safe
            DBSPExpression simplified = simplify.apply(reduced).to(DBSPExpression.class);
            if (simplified == reduced)
                break;
            reduced = simplified;
        }
        return reduced;
    }

    /** 'this' must be an expression with a tuple type.
     * @return a DBSPTupleExpression that contains all fields of this expression (cloned if necessary). */
    public List<DBSPExpression> allFields() {
        DBSPTypeTupleBase type = this.getType().to(DBSPTypeTupleBase.class);
        List<DBSPExpression> result = new ArrayList<>();
        for (int i = 0; i < type.tupFields.length; i++) {
            result.add(this.deepCopy().field(i).applyCloneIfNeeded());
        }
        return result;
    }

    /** True if this expression is a constant None for its type. */
    public boolean isNone() {
        if (this.is(IConstructor.class))
            return this.to(IConstructor.class).isNull();
        return false;
    }

    /** Check expressions for equivalence in a specified context.
     * @param context Specifies variables that are renamed.
     * @param other Expression to compare against.
     * @return True if this expression is equivalent with 'other' in the specified context.
     */
    public abstract boolean equivalent(EquivalenceContext context, DBSPExpression other);

    /** Check expressions without free variables for equivalence.
     * @param other Expression to compare against.
     * @return True if this expression is equivalent with 'other'. */
    public boolean equivalent(DBSPExpression other) {
        return EquivalenceContext.equiv(this, other);
    }

    public DBSPExpression not() {
        Utilities.enforce(this.getType().is(DBSPTypeBool.class));
        return new DBSPUnaryExpression(this.getNode(), this.getType(), DBSPOpcode.NOT, this);
    }

    /** Cache here expressions which we know are trees, to avoid re-analyzing them */
    static final AnalyzedSet<DBSPExpression> treeExpressions = new AnalyzedSet<>();

    /** If this expression is a DAG, convert it to a tree, otherwise it leave it unchanged */
    public DBSPExpression ensureTree(DBSPCompiler compiler) {
        if (treeExpressions.contains(this))
            return this;
        RepeatedExpressions repeated = new RepeatedExpressions(compiler, true, false);
        repeated.apply(this);
        DBSPExpression result = this;
        if (repeated.hasDuplicate()) {
            result = this.deepCopy();
            // A duplicated subtree may contain a closure, whose copies share
            // parameter objects; each closure in the tree must get its own.
            // The root closure's parameters are preserved: callers key analysis
            // results by them.
            result = FreshenParameters.freshenNested(compiler, result);
        }
        treeExpressions.done(result);
        return result;
    }

    public static DBSPType getJsonType(JsonNode node, JsonDecoder decoder) {
        return DBSPNode.fromJsonInner(node, "type", decoder, DBSPType.class);
    }
}
