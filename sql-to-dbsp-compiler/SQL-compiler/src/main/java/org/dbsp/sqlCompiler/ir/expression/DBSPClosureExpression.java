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
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.EquivalenceContext;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Expensive;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Projection;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ResolveReferences;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeAny;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeFunction;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.util.IIndentStream;
import org.dbsp.util.Linq;
import org.dbsp.util.Maybe;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.dbsp.util.Maybe.*;

/** An expression of the form |param0, param1, ...| body.
 *
 * <p>Invariants about parameters:
 * <ul>
 * <li>Each closure in an expression tree owns its parameter objects: the same
 * {@link DBSPParameter} object may not appear in two closures of one tree.
 * Analyses such as CanonicalForm and ValueNumbering key information by
 * parameter object and rely on this.
 *
 * <li>{@link #deepCopy()} shares the parameter objects with the copy.  This is
 * required when the copy REPLACES the original (see
 * {@link DBSPExpression#ensureTree}): analyses such as ParameterFieldUse key
 * results by the parameters of the operator's function.  A caller that instead
 * inserts a copy into a tree that also contains the original must give the
 * copies fresh parameters; see FreshenParameters.
 *
 * <li>Parameter references in the body resolve by name through lexical scopes
 * (ResolveReferences).  A parameter of a nested closure never shadows a
 * declaration of an enclosing scope.
 *
 * <li>Nested closures can CAPTURE variables of enclosing closures: the
 * closures that the frontend generates for SQL lambdas can reference the
 * parameters of enclosing lambdas and the row of the enclosing operator,
 * and lowering DBSPFlatmap generates closures that reference the parameters
 * of the enclosing closure.  Analyses of the parameters of a closure must
 * visit the bodies of the nested closures.
 * </ul> */
public final class DBSPClosureExpression extends DBSPExpression {
    public final DBSPExpression body;
    public final DBSPParameter[] parameters;

    public DBSPTypeFunction getFunctionType() {
        return this.getType().to(DBSPTypeFunction.class);
    }

    public DBSPType getResultType() {
        return this.getFunctionType().resultType;
    }

    public DBSPClosureExpression(CalciteObject node, DBSPExpression body, DBSPParameter... parameters) {
        super(node, new DBSPTypeFunction(body.getType(), Linq.map(parameters, DBSPParameter::getType, DBSPType.class)));
        this.body = body;
        this.parameters = parameters;
    }

    public DBSPClosureExpression(DBSPExpression body, DBSPParameter... variables) {
        this(CalciteObject.EMPTY, body, variables);
    }

    @Override
    public DBSPExpression deepCopy() {
        // NOTE: The copy shares the parameter objects with this closure.
        return new DBSPClosureExpression(this.getNode(), this.body.deepCopy(), this.parameters);
    }

    @Override
    public boolean equivalent(EquivalenceContext context, DBSPExpression other) {
        DBSPClosureExpression otherExpression = other.as(DBSPClosureExpression.class);
        if (otherExpression == null)
            return false;
        if (this.parameters.length != otherExpression.parameters.length)
            return false;
        EquivalenceContext newContext = context.clone();
        newContext.leftDeclaration.newContext();
        newContext.rightDeclaration.newContext();
        for (int i = 0; i < parameters.length; i++) {
            if (!this.parameters[i].getType().sameType(otherExpression.parameters[i].getType()))
                return false;
            newContext.leftDeclaration.substitute(this.parameters[i].name, this.parameters[i]);
            newContext.rightDeclaration.substitute(otherExpression.parameters[i].name, otherExpression.parameters[i]);
            newContext.leftToRight.put(this.parameters[i], otherExpression.parameters[i]);
        }
        return newContext.equivalent(this.body, otherExpression.body);
    }

    public DBSPApplyExpression call(DBSPExpression... arguments) {
        if (arguments.length != this.parameters.length)
            throw new InternalCompilerError("Received " + arguments.length +
                    " arguments, but need " + this.parameters.length, this);
        return new DBSPApplyExpression(this, arguments);
    }

    public DBSPApplyExpression call(List<DBSPExpression> arguments) {
        DBSPExpression[] args = arguments.toArray(DBSPExpression[]::new);
        return this.call(args);
    }

    @Override
    public void accept(InnerVisitor visitor) {
        VisitDecision decision = visitor.preorder(this);
        if (decision.stop()) return;
        visitor.push(this);
        visitor.property("type");
        this.type.accept(visitor);
        visitor.startArrayProperty("parameters");
        int index = 0;
        for (DBSPParameter param: this.parameters) {
            visitor.propertyIndex(index);
            index++;
            param.accept(visitor);
        }
        visitor.endArrayProperty("parameters");
        visitor.property("body");
        this.body.accept(visitor);
        visitor.pop(this);
        visitor.postorder(this);
    }

    @Override
    public boolean sameFields(IDBSPInnerNode other) {
        DBSPClosureExpression o = other.as(DBSPClosureExpression.class);
        if (o == null)
            return false;
        return this.body == o.body &&
                Linq.same(this.parameters, o.parameters);
    }

    /** A closure representing the identity function with the specified parameter. */
    public static DBSPClosureExpression id(DBSPParameter param) {
        return param.asVariable().closure(param);
    }

    /** A closure representing the identity function with the specified type. */
    public static DBSPClosureExpression id(DBSPType type) {
        DBSPParameter param = new DBSPParameter("t", type);
        return DBSPClosureExpression.id(param);
    }

    /** A closure representing the identity function with the ANY type. */
    public static DBSPClosureExpression id() {
        return DBSPClosureExpression.id(DBSPTypeAny.getDefault());
    }

    @Override
    public IIndentStream toString(IIndentStream builder) {
        return builder.append("(|")
                .join(",", this.parameters)
                .append("|").newline()
                .append(this.body)
                .append(")");
    }

    /** Counts how many times a parameter is referenced within the closure body */
    int parameterReferences(DBSPCompiler compiler, DBSPParameter param) {
        ResolveReferences resolver = new ResolveReferences(compiler, true);
        resolver.apply(this);
        return resolver.reference.count(param);
    }

    /** True if the composition this(before) can productively inline before */
    public boolean shouldInlineComposition(DBSPCompiler compiler, DBSPClosureExpression before) {
        Projection projection = new Projection(compiler, true, true);
        projection.apply(this);
        if (projection.isProjection && before.body.is(DBSPBaseTupleExpression.class)) {
            DBSPExpression[] fields = before.body.to(DBSPBaseTupleExpression.class).fields;
            if (projection.hasIoMap() && this.parameters.length == 1 && fields != null) {
                // Do not inline a projection that duplicates an expensive field
                Set<Integer> seen = new HashSet<>();
                for (int field : projection.getIoMap().getFieldsOfInput(0))
                    if (!seen.add(field) && Expensive.isExpensive(compiler, fields[field]))
                        return false;
            }
            return true;
        } else {
            int refCount = this.parameterReferences(compiler, this.parameters[0]);
            if (refCount <= 1)
                // Parameter referenced only once: allow inlining
                return true;
            return !Expensive.isExpensive(compiler, before);
        }
    }

    /** This closure applied to an element of a collection: an element (key, value) of an indexed Z-set
     * as {@code (&key, &value)}, any other element as a reference */
    public DBSPExpression callOnElement(DBSPExpression element) {
        if (element.getType().is(DBSPTypeRawTuple.class))
            return this.call(element.createKVRefRawTuple());
        return this.call(element.borrow());
    }

    /** Compose this closure by applying it after the 'before'
     * closure expression.  This closure must have exactly 1
     * parameter, while the before one can have multiple ones.
     * parameter, while the before one can have multiple ones.
     * @param before Closure to compose.
     * @param inline If {@link Maybe#YES}, inline the call,
     *              If {@link Maybe#NO},  use a temporary variable,
     *              If {@link Maybe#MAYBE} use a heuristic. */
    public DBSPClosureExpression applyAfter(
            DBSPCompiler compiler, DBSPClosureExpression before, Maybe inline) {
        if (this.parameters.length != 1)
            throw new InternalCompilerError("Expected closure with 1 parameter", this);

        boolean shouldInline;
        if (inline == MAYBE)
            shouldInline = this.shouldInlineComposition(compiler, before);
        else
            shouldInline = inline.toBool();

        if (shouldInline) {
            DBSPClosureExpression first = before;
            String name = this.parameters[0].name;
            if (Linq.any(before.parameters, p -> p.name.equals(name))) {
                // Rename the parameters of before, so that the parameter of this closure does not shadow them
                DBSPVariablePath[] fresh = Linq.map(
                        before.parameters, p -> p.getType().var(), DBSPVariablePath.class);
                first = before.call(fresh).closure(fresh).reduce(compiler).to(DBSPClosureExpression.class);
            }
            DBSPExpression apply = this.call(first.body.borrow());
            DBSPClosureExpression closure = apply.closure(first.parameters);
            DBSPExpression reduced = closure.reduce(compiler);
            return reduced.to(DBSPClosureExpression.class);
        } else {
            DBSPLetExpression let = new DBSPLetExpression(this.parameters[0].asVariable(),
                    before.body.borrow(), this.body);
            return let.closure(before.parameters);
        }
    }

    @SuppressWarnings("unused")
    public static DBSPClosureExpression fromJson(JsonNode node, JsonDecoder decoder) {
        // Read in the order accept(InnerVisitor) writes; the type is read only to define the
        // nodes that the parameters and the body refer to
        fromJsonInner(node, "type", decoder, DBSPType.class);
        List<DBSPParameter> parameters = fromJsonInnerList(node, "parameters", decoder, DBSPParameter.class);
        DBSPExpression body = fromJsonInner(node, "body", decoder, DBSPExpression.class);
        return new DBSPClosureExpression(CalciteObject.EMPTY, body, parameters.toArray(new DBSPParameter[0]));
    }
}