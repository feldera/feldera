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

package org.dbsp.sqlCompiler.ir.type;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.errors.UnsupportedException;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.ir.DBSPNode;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPPathExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.path.DBSPPath;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRef;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBaseType;
import org.dbsp.util.IIndentStream;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.Objects;

public abstract class DBSPType extends DBSPNode implements IDBSPInnerNode {
    public final DBSPTypeCode code;
    /** True if this type may include null values. */
    public final boolean mayBeNull;

    protected DBSPType(CalciteObject node, DBSPTypeCode code, boolean mayBeNull) {
        super(node);
        this.mayBeNull = mayBeNull;
        this.code = code;
    }

    protected DBSPType(boolean mayBeNull, DBSPTypeCode code) {
        this(CalciteObject.EMPTY, code, mayBeNull);
    }

    public void wrapOption(IIndentStream builder, String type) {
        if (this.mayBeNull) {
            builder.append("Option<").append(type).append(">");
            return;
        }
        builder.append(type);
    }

    /** Number of generic arguments for this type's Rust implementation */
    public int genericArgumentCount() {
        return 0;
    }

    /** Write the generic arguments to the specified stream
     * @param first If true, no comma is necessary prior to the first argument
     * @return  True if the next argument is the first. */
    public boolean emitGenericArguments(IIndentStream builder, boolean first) {
        return first;
    }

    /** True if this type and the other type represent the same underlying type. */
    public abstract boolean sameType(DBSPType other);

    /** True if the ROW types within this type and within {@code other} have the same field names, which
     * {@link #sameType} ignores.  The two types must be the same except for nullability. */
    public boolean sameFieldNames(DBSPType other) {
        return true;
    }

    @SuppressWarnings("BooleanMethodIsAlwaysInverted")
    public boolean sameNullability(DBSPType other) {
        return this.mayBeNull == other.mayBeNull;
    }

    public boolean sameNullability(IDBSPInnerNode node) {
        DBSPType type = node.as(DBSPType.class);
        if (type == null) return false;
        return this.sameNullability(type);
    }

    public static boolean sameTypes(DBSPType[] left, DBSPType[] right) {
        if (left.length != right.length)
            return false;
        for (int i = 0; i < left.length; i++) {
            if (!left[i].sameType(right[i]))
                return false;
        }
        return true;
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof DBSPType))
            return false;
        return this.sameType((DBSPType)obj);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(this.mayBeNull);
    }

    /**
     * Return a copy of this type with the mayBeNull bit set to the specified value.
     * @param mayBeNull  Value for the mayBeNull bit.
     */
    public abstract DBSPType withMayBeNull(boolean mayBeNull);

    public DBSPType ref() {
        return new DBSPTypeRef(this);
    }

    public DBSPType ref(boolean mutable) {
        return new DBSPTypeRef(this, mutable, false);
    }

    public DBSPVariablePath var() {
        return new DBSPVariablePath(this);
    }

    public DBSPVariablePath var(CalciteObject node) {
        return new DBSPVariablePath(node, this);
    }

    public DBSPPathExpression path(DBSPPath path) {
        return new DBSPPathExpression(this, path);
    }

    /** Given a type that is expected to be a reference type,
     * compute the type that is the dereferenced type. */
    public DBSPType deref() {
        throw new InternalCompilerError("Deref of " + this);
    }

    /** The type that this type references, or this type if it is not a reference type. */
    public DBSPType derefIfNeeded() {
        return this;
    }

    /** True if this type has a Rust 'copy' method. */
    public boolean hasCopy() {
        return true;
    }

    /** Returns "N" if the type may be nullable, "" otherwise.
     * Used in the code generation. */
    public String nullableSuffix() {
        return this.mayBeNull ? "N" : "";
    }

    /** Returns "N" if the type may be nullable, "_" otherwise.
     * Used in the code generation. */
    public String nullableUnderlineSuffix() {
        return this.mayBeNull ? "N" : "_";
    }

    @Nullable
    public String asSqlString() {
        return this.code.sqlName;
    }

    /** The name of the type as used in the runtime library.
     * Only defined for base types. */
    public String baseTypeWithSuffix() {
        if (this.is(DBSPTypeBaseType.class))
            return this.to(DBSPTypeBaseType.class).shortName() + this.nullableSuffix();
        // The following is necessary to allow some programs to be emitted as dot
        // before they are lowered.
        return this + this.nullableSuffix();
    }

    /** Returns a lambda which casts the current type to the specified type. */
    public DBSPClosureExpression caster(DBSPType to, DBSPCastExpression.CastType safe) {
            DBSPVariablePath var = this.ref().var();
            return var.deref()
                    .applyCloneIfNeeded()
                    .cast(CalciteObject.EMPTY, to, safe)
                    .closure(var);
    }

    /** Type must be nullable.
     * Return an expression that has a value of this type with value None. */
    public DBSPExpression none() {
        return DBSPLiteral.none(this);
    }

    /** Used for implementing some aggregates */
    public abstract DBSPExpression defaultValue();

    public boolean sameTypeIgnoringNullability(DBSPType type) {
        if (this.mayBeNull == type.mayBeNull)
            return this.sameType(type);
        // Types of different classes are different; withMayBeNull fails for some, e.g., str
        if (this.getClass() != type.getClass())
            return false;
        return this.withMayBeNull(true).sameType(type.withMayBeNull(true));
    }

    /** An expression containing the minimum value of the given type.
     * Only defined if the all the fields implement IsBoundedType;
     * will throw otherwise. */
    public DBSPExpression minimumValue() {
        if (this.is(DBSPTypeTupleBase.class)) {
            DBSPTypeTupleBase tuple = this.to(DBSPTypeTupleBase.class);
            DBSPExpression[] mins = Linq.map(tuple.tupFields, DBSPType::minimumValue, DBSPExpression.class);
            return tuple.makeTuple(mins);
        } else if (this.is(IsBoundedType.class)) {
            return this.to(IsBoundedType.class).getMinValue();
        } else {
            throw new UnsupportedException("Type " + this.asSqlString() + " has no minimum value", this.getNode());
        }
    }

    /** Number of fields in the type.  Note: containers have size 1.
     * RAW tuples have the sum of the fields, while regular tuples have the count of the fields. */
    public abstract int getToplevelFieldCount();

    protected static boolean fromJsonMayBeNull(JsonNode node) {
        return Utilities.getBooleanProperty(node, "mayBeNull");
    }
}
