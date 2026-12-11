package org.dbsp.sqlCompiler.compiler.backend.rust;

import org.dbsp.sqlCompiler.ir.IDBSPNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPLazyExpression;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeVariant;
import org.dbsp.util.IIndentStream;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Base class for generating Rust code */
public abstract class BaseRustCodeGenerator implements ICodeGenerator {
    static int crdId = 0;
    final int id;
    /** List of nodes containing test code */
    protected final List<IDBSPNode> testNodes;
    /** List of nodes to generate code for */
    protected final List<IDBSPNode> toWrite;
    /** List of crate names that are dependencies for this one */
    protected final List<String> dependencies;
    /** Stream where code is generated; set by {@link BaseRustCodeGenerator#setOutputBuilder} */
    @Nullable
    protected IIndentStream outputBuilder = null;
    boolean generateUdfInclude = true;
    boolean generateMalloc = true;
    boolean generateTuples = true;

    protected BaseRustCodeGenerator() {
        this.id = crdId++;
        this.toWrite = new ArrayList<>();
        this.testNodes = new ArrayList<>();
        this.dependencies = new ArrayList<>();
    }

    public BaseRustCodeGenerator withGenerateTuples(boolean generate) {
        this.generateTuples = generate;
        return this;
    }

    public BaseRustCodeGenerator withUdf(boolean udf) {
        this.generateUdfInclude = udf;
        return this;
    }

    public BaseRustCodeGenerator withMalloc(boolean malloc) {
        this.generateMalloc = malloc;
        return this;
    }

    protected String dbspCircuit(boolean topLevel) {
        return topLevel ? "RootCircuit" : "NestedCircuit";
    }

    @Override
    public void setOutputBuilder(IIndentStream stream) {
        this.outputBuilder = stream;
    }

    public IIndentStream builder() {
        return Objects.requireNonNull(this.outputBuilder);
    }

    @Override
    public void add(IDBSPNode node) {
        this.toWrite.add(node);
    }

    @Override
    public void addTest(IDBSPNode node) { this.testNodes.add(node); }

    @Override
    public void addDependency(String crate) {
        this.dependencies.add(crate);
    }

    /** Preamble used for all compilations. */
    public static final String COMMON_PREAMBLE = """
            // Automatically-generated file
            #![allow(dead_code)]
            #![allow(non_snake_case)]
            #![allow(non_camel_case_types)]
            #![allow(unused_imports)]
            #![allow(unused_parens)]
            #![allow(unused_variables)]
            #![allow(unused_mut)]
            #![allow(unconditional_panic)]
            #![allow(non_upper_case_globals)]
            """;

    private static final String ALLOW_DEPRECATED_PREAMBLE = """
            #![allow(deprecated)]
            """;

    /** The preamble that silences deprecation warnings in a crate that contains
     * no user-written code.
     *
     * <p>A program that sets {@code FELDERA_FLAT_VARIANT=OFF} keeps the legacy
     * enum {@code Variant} representation, which the generated code names
     * throughout, and a pipeline build would report each use.  Other programs
     * never name the enum, so the preamble would only hide real deprecations. */
    public static String allowDeprecatedPreamble() {
        return DBSPTypeVariant.legacyRepresentation() ? ALLOW_DEPRECATED_PREAMBLE : "";
    }

    public static final String ALLOC_PREAMBLE = """
            #[cfg(not(target_env = "msvc"))]
            #[global_allocator]
            static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
            #[allow(non_upper_case_globals)]
            #[export_name = "malloc_conf"]
            pub static malloc_conf: &[u8] = b"prof:true,prof_active:true,lg_prof_sample:19\\0";
            """;

    /** Emitted only for circuits that register their streams in a Catalog.
     * Handles mode (--handles) needs no Catalog, and omitting the import lets the
     * generated crates drop static-connectors and its dependencies entirely. */
    public static final String CATALOG_PREAMBLE = """
            use static_connectors::{Catalog, CircuitCatalog};
            """;

    public static final String STANDARD_PREAMBLE = """
            use dbsp::{
                algebra::{ZSet, MulByRef, F32, F64, Semigroup, SemigroupValue, ZRingValue,
                     UnimplementedSemigroup, DefaultSemigroup, HasOne, HasZero, AddByRef, NegByRef,
                     AddAssignByRef,
                },
                circuit::{
                    checkpointer::Checkpoint,
                    circuit_builder::CircuitBase,
                    Circuit, CircuitConfig,
                    NestedCircuit,
                    RegionName,
                    RootCircuit,
                    Stream,
                    StepSize
                },
                operator::{
                    apply_n,
                    dynamic::aggregate::{ArgMinSome, Max, Min, MinSome1, Postprocess},
                    dynamic::balance::*,
                    dynamic::distinct::DistinctFactories,
                    ConstantGenerator,
                    IncrementalConstantGenerator,
                    Generator,
                    Fold,
                    group::WithCustomOrd,
                    time_series::{RelRange, RelOffset, OrdPartitionedIndexedZSet, OrdPartitionedOverStream},
                    MaxSemigroup,
                    MinSemigroup,
                    CmpFunc,
                },
                define_inner_star_join, define_inner_star_join_index, define_inner_star_join_flatmap,
                OrdIndexedZSet, OrdZSet,
                TypedBox,
                utils::*,
                zset,
                indexed_zset,
                DBWeight,
                ZWeight,
                DBData,
                DBSPHandle,
                Error,
                Runtime,
                NumEntries,
                MapHandle, LazyMapHandle, ZSetHandle, OutputHandle,
                dynamic::{DynData,DynDataTyped},
                typed_batch::SpineSnapshot,
            };
            use feldera_types::{
                program_schema::SqlIdentifier,
                deserialize_table_record, serialize_table_record,
            };
            use size_of::*;
            use ::serde::{Deserialize,Serialize};
            use std::{
                collections::BTreeMap,
                convert::identity,
                ops::Neg,
                fmt::{Debug, Formatter, Result as FmtResult},
                path::Path,
                marker::PhantomData,
                sync::Arc,
            };
            use core::cmp::Ordering;
            use feldera_sqllib::*;
            use std::sync::OnceLock;
            use arcstr::ArcStr;
            """ +
            "use " + DBSPLazyExpression.RUST_CRATE + ";\n";
}
