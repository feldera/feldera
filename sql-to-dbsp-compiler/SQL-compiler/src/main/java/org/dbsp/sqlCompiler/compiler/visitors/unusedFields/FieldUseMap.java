package org.dbsp.sqlCompiler.compiler.visitors.unusedFields;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRef;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.util.ICastable;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;

/** Given a value with a type keeps track of which fields of the type are being used.
 * Note: this structure is mutable, and it is occasionally updated by calling {@link FieldUseMap#setUsed}. */
public class FieldUseMap {
    /** Base class for representing field usage information */
    public static abstract class FieldInfo implements ICastable {
        static long crtId = 0;
        final long id;
        protected final DBSPType type;

        FieldInfo(DBSPType type) {
            this.id = crtId++;
            this.type = type;
        }

        DBSPType getType() {
            return this.type;
        }

        abstract boolean anyUsed();
        abstract boolean anyUnused();
        abstract int size();
        /** Mark all bits as used */
        abstract void setUsed();
        abstract int getCompressedIndex(int originalIndex);
        /** Type compressed up to the specified depth.
         * E.g, [X, [X, _], _]
         * - compressed to depth 1 is [X, [X, _]]
         * - compressed to depth 2 is [X, [X]] */
        abstract @Nullable DBSPType compressedType(int depth);
        /** Get an expression that contains all used fields
         *
         * @param from has a type of this.type.
         * @param depth Depth up to which unused fields are trimmed. */
        abstract @Nullable DBSPExpression allUsedFields(DBSPExpression from, int depth);

        /** Factory */
        static FieldInfo create(DBSPType type, boolean used) {
            if (type.is(DBSPTypeRef.class)) {
                DBSPType ref = type.to(DBSPTypeRef.class);
                FieldInfo field = FieldInfo.create(ref.deref(), used);
                return new Ref(type, field);
            } else if (type.is(DBSPTypeTupleBase.class)) {
                DBSPTypeTupleBase tuple = type.to(DBSPTypeTupleBase.class);
                List<FieldInfo> fields = Linq.map(Linq.list(tuple.tupFields), t -> FieldInfo.create(t, used));
                return new BitList(tuple, fields);
            } else {
                return new Atomic(type, used);
            }
        }

        /** The union of the fields used in this and fieldInfo */
        public abstract FieldInfo reduce(FieldInfo fieldInfo);

        public abstract FieldInfo project(int depth);

        /** True if this and other mark the same fields as used */
        abstract boolean sameUse(FieldInfo other);

        /** The same uses as this, described for the type that 'present' compresses to.
         * Each field used in this is used in 'present'.
         * @param depth  Depth up to which 'present' is compressed. */
        abstract FieldInfo relativeTo(FieldInfo present, int depth);
    }

    /** A reference to a FieldInfo */
    static final class Ref extends FieldInfo {
        private final FieldInfo field;

        public Ref(DBSPType type, FieldInfo field) {
            super(type);
            this.field = field;
        }

        @Override
        public boolean anyUsed() {
            return this.field.anyUsed();
        }

        @Override
        public boolean anyUnused() {
            return this.field.anyUnused();
        }

        @Override
        public int size() {
            return this.field.size();
        }

        @Override
        public void setUsed() {
            this.field.setUsed();
        }

        @Override
        public int getCompressedIndex(int originalIndex) {
            throw new InternalCompilerError("Should not be called");
        }

        @Nullable @Override
        public DBSPType compressedType(int depth) {
            DBSPType type = this.field.compressedType(depth);
            if (type == null)
                return null;
            return type.ref();
        }

        @Nullable @Override
        public DBSPExpression allUsedFields(DBSPExpression from, int depth) {
            return this.field.allUsedFields(from.deref(), depth);
        }

        @Override
        public FieldInfo reduce(FieldInfo fieldInfo) {
            Utilities.enforce(this.type.sameType(fieldInfo.type));
            return new Ref(this.type, this.field.reduce(fieldInfo.to(Ref.class).field));
        }

        @Override
        public FieldInfo project(int depth) {
            var proj = this.field.project(depth);
            return new Ref(this.type, proj);
        }

        @Override
        boolean sameUse(FieldInfo other) {
            return this.field.sameUse(other.to(Ref.class).field);
        }

        @Override
        FieldInfo relativeTo(FieldInfo present, int depth) {
            FieldInfo relative = this.field.relativeTo(present.to(Ref.class).field, depth);
            return new Ref(relative.getType().ref(), relative);
        }

        @Override
        public String toString() {
            return "Ref(" + this.field + ")";
        }
    }

    /** An atomic value */
    static final class Atomic extends FieldInfo {
        private boolean used;

        private Atomic(DBSPType type, boolean used) {
            super(type);
            this.used = used;
        }

        public void setUsed() {
            this.used = true;
        }

        @Override
        public DBSPType getType() {
            return this.type;
        }

        @Override
        public boolean anyUsed() {
            return this.used;
        }

        @Override
        public boolean anyUnused() {
            return !this.used;
        }

        @Override
        public String toString() {
            return this.used ? "X" : "_";
        }

        @Override
        public int size() {
            return 1;
        }

        @Override
        public int getCompressedIndex(int originalIndex) {
            throw new RuntimeException("Compressed index of scalar type");
        }

        @Override
        public FieldInfo project(int depth) {
            return this;
        }

        @Nullable @Override
        public DBSPType compressedType(int depth) {
            if (!this.used)
                return new DBSPTypeTuple();
            return this.type;
        }

        @Override @Nullable
        public DBSPExpression allUsedFields(DBSPExpression from, int depth) {
            if (!this.used)
                return new DBSPTupleExpression();
            return from.applyCloneIfNeeded();
        }

        @Override
        public FieldInfo reduce(FieldInfo other) {
            Utilities.enforce(this.type.sameType(other.type));
            Atomic oa = other.to(Atomic.class);
            return new Atomic(this.type, this.used || oa.used);
        }

        @Override
        boolean sameUse(FieldInfo other) {
            return this.used == other.to(Atomic.class).used;
        }

        @Override
        FieldInfo relativeTo(FieldInfo present, int depth) {
            if (present.anyUsed())
                return new Atomic(this.type, this.used);
            Utilities.enforce(!this.used);
            // An unused field of a raw tuple compresses to the empty tuple
            return FieldInfo.create(new DBSPTypeTuple(), false);
        }
    }

    static final class BitList extends FieldInfo {
        private final List<FieldInfo> fields;

        private BitList(DBSPTypeTupleBase type, List<FieldInfo> fields) {
            super(type);
            this.fields = fields;
        }

        boolean isRaw() {
            return this.getTupleType().isRaw();
        }

        public FieldInfo field(int index) {
            return this.fields.get(index);
        }

        @Override
        public DBSPType getType() {
            return this.type;
        }

        public void setUsed(int index) {
            this.fields.get(index).setUsed();
        }

        @Override
        public boolean anyUsed() {
            // Special case: pretend that an empty tuple is used
            if (this.size() == 0)
                return true;
            return Linq.any(this.fields, FieldInfo::anyUsed);
        }

        @Override
        public boolean anyUnused() {
            return Linq.any(this.fields, FieldInfo::anyUnused);
        }

        @Override
        public String toString() {
            return (this.isRaw() ? "Raw" : "") + Linq.map(this.fields, Object::toString);
        }

        @Override
        public int size() {
            return this.fields.size();
        }

        public int getCompressedSize() {
            int compressedSize = 0;
            for (int i = 0; i < this.size(); i++) {
                if (this.fields.get(i).anyUsed() || this.isRaw())
                    compressedSize++;
            }
            return compressedSize;
        }

        @Override
        public void setUsed() {
            for (FieldInfo info: this.fields) {
                info.setUsed();
            }
        }

        @Override
        public int getCompressedIndex(int originalIndex) {
            Utilities.enforce(originalIndex < this.size());
            Utilities.enforce(originalIndex >= 0);
            int index = originalIndex;
            for (int i = 0; i < originalIndex; i++) {
                if (!this.fields.get(i).anyUsed() && !this.isRaw()) {
                    index--;
                }
            }
            return index;
        }

        public DBSPTypeTupleBase getTupleType() {
            return this.type.to(DBSPTypeTupleBase.class);
        }

        @Override
        public DBSPType compressedType(int depth) {
            if (depth == 0)
                return this.type;
            List<DBSPType> fields = new ArrayList<>();
            for (int i = 0; i < this.size(); i++) {
                if (this.fields.get(i).anyUsed() || this.isRaw()) {
                    DBSPType type = this.fields.get(i).compressedType(depth - 1);
                    fields.add(type);
                }
            }
            return this.getTupleType().makeRelatedTupleType(fields);
        }

        @Override
        public DBSPExpression allUsedFields(DBSPExpression from, int depth) {
            if (depth == 0)
                return from.applyCloneIfNeeded();

            boolean isRaw = this.getTupleType().isRaw();
            int size = isRaw ? this.size() : this.getCompressedSize();
            DBSPExpression[] fields = new DBSPExpression[size];
            int index = 0;
            for (int i = 0; i < this.size(); i++) {
                if (this.fields.get(i).anyUsed() || isRaw) {
                    // For raw tuples never discard fields, rather return Tup0.
                    DBSPExpression field;
                    if (from.getType().mayBeNull) {
                        field = from.neverFailsUnwrap(from.getNode()).field(i);
                    } else {
                        field = from.field(i);
                    }
                    DBSPExpression expr = this.fields.get(i).allUsedFields(field, depth - 1);
                    Utilities.enforce(expr != null);
                    fields[index] = expr;
                    index++;
                }
            }
            Utilities.enforce(index == size);
            if (isRaw) {
                return new DBSPRawTupleExpression(fields);
            } else {
                DBSPExpression result = new DBSPTupleExpression(this.type.mayBeNull, fields);
                if (from.getType().mayBeNull) {
                    result = new DBSPIfExpression(result.getNode(), from.is_null(), result.getType().none(), result);
                }
                return result;
            }
        }

        public List<Integer> allUsedFields() {
            List<Integer> result = new ArrayList<>();
            for (int i = 0; i < this.size(); i++)
                if (this.fields.get(i).anyUsed())
                    result.add(i);
            return result;
        }

        @Override
        public FieldInfo reduce(FieldInfo other) {
            Utilities.enforce(this.type.sameType(other.type));
            BitList ol = other.to(BitList.class);
            Utilities.enforce(this.size() == ol.size());
            List<FieldInfo> bits = Linq.zip(this.fields, ol.fields, FieldInfo::reduce);
            return new BitList(this.getTupleType(), bits);
        }

        @Override
        public FieldInfo project(int depth) {
            if (depth == 0) {
                if (this.anyUsed())
                    return FieldInfo.create(this.type, true);
                return this;
            }
            List<FieldInfo> fields = new ArrayList<>(this.size());
            for (int i = 0; i < this.size(); i++) {
                FieldInfo info = this.fields.get(i);
                info = info.project(depth-1);
                fields.add(info);
            }
            return new BitList(this.getTupleType(), fields);
        }

        @Override
        boolean sameUse(FieldInfo other) {
            BitList ol = other.to(BitList.class);
            Utilities.enforce(this.size() == ol.size());
            for (int i = 0; i < this.size(); i++)
                if (!this.fields.get(i).sameUse(ol.fields.get(i)))
                    return false;
            return true;
        }

        /** True if compression keeps field 'index' */
        boolean keepsField(int index) {
            return this.isRaw() || this.fields.get(index).anyUsed();
        }

        @Override
        FieldInfo relativeTo(FieldInfo present, int depth) {
            BitList pl = present.to(BitList.class);
            Utilities.enforce(this.size() == pl.size());
            if (depth == 0)
                // Compression stops at this depth
                return this;
            List<FieldInfo> kept = new ArrayList<>();
            for (int i = 0; i < this.size(); i++) {
                if (pl.keepsField(i))
                    kept.add(this.fields.get(i).relativeTo(pl.fields.get(i), depth - 1));
                else
                    Utilities.enforce(!this.fields.get(i).anyUsed());
            }
            DBSPTypeTupleBase type = pl.compressedType(depth).to(DBSPTypeTupleBase.class);
            return new BitList(type, kept);
        }

        public FieldInfo slice(int start, int endExclusive) {
            Utilities.enforce((endExclusive >= start));
            DBSPTypeTupleBase type = this.getTupleType().slice(start, endExclusive);
            List<FieldInfo> fields = this.fields.subList(start, endExclusive);
            return new BitList(type, fields);
        }
    }

    private final FieldInfo fieldInfo;

    /** Crate a FieldUseMap where all the bits have the same value.
     *
     * @param type  Type of the fields represented
     * @param used  IF true all fields are used, else they are all unused. */
    public FieldUseMap(DBSPType type, boolean used) {
        this.fieldInfo = FieldInfo.create(type, used);
    }

    private FieldUseMap(FieldInfo info) {
        this.fieldInfo = info;
    }

    /** Depth of the fields of the rows of 'port' that can be unused: the fields of T for a
     * ZSet of T, the fields of K and V for an IndexedZSet */
    public static int depth(OutputPort port) {
        return port.outputType().is(DBSPTypeIndexedZSet.class) ? 2 : 1;
    }

    @SuppressWarnings("BooleanMethodIsAlwaysInverted")
    public boolean hasUnusedFields(int depth) {
        FieldInfo project = this.fieldInfo.project(depth);
        return project.anyUnused();
    }

    public boolean hasUnusedFields() {
        return this.fieldInfo.anyUnused();
    }

    public boolean isEmpty() {
        return !this.fieldInfo.anyUsed();
    }

    static FieldUseMap identity(DBSPType type) {
        return new FieldUseMap(type, true);
    }

    public int getNewIndex(int originalIndex) {
        return this.fieldInfo.getCompressedIndex(originalIndex);
    }

    public FieldUseMap field(int fieldNo) {
        return new FieldUseMap(this.fieldInfo.to(BitList.class).field(fieldNo));
    }

    /** Compress type only to the specified depth */
    @Nullable DBSPType compressedType(int depth) {
        return this.fieldInfo.compressedType(depth);
    }

    public DBSPType getType() {
        return this.fieldInfo.getType();
    }

    /** Get a projection that only preserves the used bits */
    @Nullable
    public DBSPClosureExpression getProjection(int depth) {
        DBSPVariablePath var = this.getType().var();
        DBSPExpression body = this.fieldInfo.allUsedFields(var, depth);
        if (body == null)
            return null;
        return body.closure(var.asParameter());
    }

    @Override
    public String toString() {
        return this.fieldInfo.toString();
    }

    public int size() {
        return this.fieldInfo.size();
    }

    public void setUsed() {
        this.fieldInfo.setUsed();
    }

    public void setUsed(int index) {
        this.fieldInfo.to(BitList.class).setUsed(index);
    }

    public boolean isUsed(int index) {
        return this.fieldInfo.to(BitList.class).fields.get(index).anyUsed();
    }

    public boolean isRef() {
        return this.fieldInfo.is(Ref.class);
    }

    public List<Integer> getUsedFields() {
        return this.fieldInfo.to(BitList.class).allUsedFields();
    }

    /** Usage bits in declaration order. References do not add a level of nesting. */
    List<Boolean> usageAtDepth(int depth) {
        List<Boolean> result = new ArrayList<>();
        collectUsage(this.fieldInfo, depth, result);
        return result;
    }

    private static void collectUsage(FieldInfo info, int depth, List<Boolean> result) {
        while (info instanceof Ref ref)
            info = ref.field;
        if (depth > 0 && info instanceof BitList tuple) {
            for (var field : tuple.fields)
                collectUsage(field, depth - 1, result);
        } else {
            result.add(info.anyUsed());
        }
    }

    /** Fields read from a tuple at its original path within a closure parameter. */
    public record TupleUsage(List<Integer> path, List<Boolean> used) {}

    List<TupleUsage> tupleUsage(int depth) {
        List<TupleUsage> result = new ArrayList<>();
        collectTuples(this.fieldInfo, depth, new ArrayList<>(), result);
        return result;
    }

    private static void collectTuples(FieldInfo info, int depth, List<Integer> path, List<TupleUsage> result) {
        while (info instanceof Ref ref)
            info = ref.field;
        if (depth <= 0 || !(info instanceof BitList tuple))
            return;
        result.add(new TupleUsage(List.copyOf(path), Linq.map(tuple.fields, FieldInfo::anyUsed)));
        if (depth > 1) {
            for (int i = 0; i < tuple.size(); i++) {
                path.add(i);
                collectTuples(tuple.field(i), depth - 1, path, result);
                path.remove(path.size() - 1);
            }
        }
    }

    public FieldUseMap borrow() {
        return new FieldUseMap(new Ref(this.getType().ref(), this.fieldInfo));
    }

    public FieldUseMap deref() {
        return new FieldUseMap(this.fieldInfo.to(Ref.class).field);
    }

    /** Find the union of the used fields in 'this' and 'with' */
    public FieldUseMap reduce(FieldUseMap with) {
        return new FieldUseMap(this.fieldInfo.reduce(with.fieldInfo));
    }

    public FieldUseMap project(int depth) { return new FieldUseMap(this.fieldInfo.project(depth)); }

    /** True if compression keeps field 'index' of this tuple */
    public boolean keepsField(int index) {
        return this.fieldInfo.to(BitList.class).keepsField(index);
    }

    /** True if this and other mark the same fields as used */
    public boolean sameUse(FieldUseMap other) {
        return this.fieldInfo.sameUse(other.fieldInfo);
    }

    /** The same uses as this, described for the type that 'present' compresses to.
     * Each field used in this is used in 'present'.
     * @param depth  Depth up to which 'present' is compressed. */
    public FieldUseMap relativeTo(FieldUseMap present, int depth) {
        return new FieldUseMap(this.fieldInfo.relativeTo(present.fieldInfo, depth));
    }

    public static FieldUseMap reduce(List<FieldUseMap> maps) {
        Utilities.enforce(!maps.isEmpty());
        FieldUseMap current = maps.get(0);
        for (int i = 1; i < maps.size(); i++) {
            current = current.reduce(maps.get(i));
        }
        return current;
    }

    /** Make a {@link FieldUseMap} for a tuple from a list of use maps for each of the tuple's fields */
    public static FieldUseMap list(DBSPTypeTupleBase type, List<FieldUseMap> fields) {
        return new FieldUseMap(new BitList(type, Linq.map(fields, f -> f.fieldInfo)));
    }

    public FieldUseMap slice(int start, int endExclusive) {
        return new FieldUseMap(this.fieldInfo.to(BitList.class).slice(start, endExclusive));
    }
}
