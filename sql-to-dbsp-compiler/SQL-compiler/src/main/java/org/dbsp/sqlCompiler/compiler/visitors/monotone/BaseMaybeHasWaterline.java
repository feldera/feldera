package org.dbsp.sqlCompiler.compiler.visitors.monotone;

/** Base class of the types with waterline information */
public abstract class BaseMaybeHasWaterline implements IMaybeHasWaterline {
    static long nextId = 0;
    final long id;

    protected BaseMaybeHasWaterline() {
        this.id = nextId++;
    }

    public long getId() {
        return this.id;
    }
}
