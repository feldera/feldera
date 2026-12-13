package org.dbsp.sqlCompiler.ir.expression.literal;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.ir.ISameValue;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeVoid;
import org.dbsp.util.IIndentStream;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;

/** The value {@code ()}, the only value of {@link DBSPTypeVoid}. */
public final class DBSPVoidLiteral extends DBSPLiteral {
    public DBSPVoidLiteral() {
        super(CalciteObject.EMPTY, DBSPTypeVoid.INSTANCE, false);
    }

    @Override
    public void accept(InnerVisitor visitor) {
        VisitDecision decision = visitor.preorder(this);
        if (decision.stop()) return;
        visitor.push(this);
        visitor.pop(this);
        visitor.postorder(this);
    }

    @Override
    public DBSPLiteral getWithNullable(boolean mayBeNull) {
        Utilities.enforce(!mayBeNull, () -> "() has no nullable form");
        return this;
    }

    @Override
    public boolean hasNullableForm() {
        return false;
    }

    @Override
    public String toSqlString() {
        return "";
    }

    @Override
    public boolean sameValue(@Nullable ISameValue o) {
        return o != null && o.is(DBSPVoidLiteral.class);
    }

    @Override
    public DBSPExpression deepCopy() {
        return new DBSPVoidLiteral();
    }

    @Override
    public IIndentStream toString(IIndentStream builder) {
        return builder.append("()");
    }

    @SuppressWarnings("unused")
    public static DBSPVoidLiteral fromJson(JsonNode node, JsonDecoder decoder) {
        return new DBSPVoidLiteral();
    }
}
