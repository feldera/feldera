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

package org.dbsp.sqlCompiler.compiler.backend.rust;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.annotation.RegionAnnotation;
import org.dbsp.sqlCompiler.circuit.annotation.JoinStrategy;
import org.dbsp.sqlCompiler.circuit.operator.*;
import org.dbsp.sqlCompiler.circuit.operator.primitives.*;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.annotation.OperatorHash;
import org.dbsp.sqlCompiler.circuit.annotation.Recursive;
import org.dbsp.sqlCompiler.circuit.DBSPDeclaration;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.InputColumnMetadata;
import org.dbsp.sqlCompiler.compiler.ProgramMetadata;
import org.dbsp.sqlCompiler.compiler.backend.rust.multi.CircuitWriter;
import org.dbsp.sqlCompiler.compiler.backend.rust.multi.ProjectDeclarations;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.errors.UnimplementedException;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.ProgramIdentifier;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlCreateView;
import org.dbsp.sqlCompiler.compiler.frontend.statements.IHasSchema;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.CanonicalForm;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.MultisetAnalysis;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CollectSourcePositions;
import org.dbsp.sqlCompiler.compiler.visitors.outer.DeclareComparators;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitPostfix;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.IDBSPNode;
import org.dbsp.sqlCompiler.ir.IDBSPOuterNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.DBSPWindowBoundExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPISizeLiteral;
import org.dbsp.sqlCompiler.ir.expression.DBSPIndexedZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStrLiteral;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.statement.DBSPFunctionItem;
import org.dbsp.sqlCompiler.ir.statement.DBSPStaticItem;
import org.dbsp.sqlCompiler.ir.statement.DBSPStructItem;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeStream;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeStruct;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBool;
import org.dbsp.util.Bijection;
import org.dbsp.util.HashString;
import org.dbsp.util.IIndentStream;
import org.dbsp.util.IndentStream;
import org.dbsp.util.IndentStreamBuilder;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** This visitor generates a Rust implementation of a circuit. */
public class ToRustVisitor extends CircuitVisitor {
    protected final IIndentStream builder;
    public final ToRustInnerVisitor innerVisitor;
    final boolean useHandles;
    /** How are nodes named in Rust?  false - human-friendly, true - compiler-friendly */
    boolean preferHash = false;
    final CompilerOptions options;
    final ProgramMetadata metadata;
    final ProjectDeclarations globalDeclarations;
    /** Declarations inside a circuit */
    final Set<String> perCircuitDeclarations;
    final SourcePositionResource sourcePositionResource;
    final CircuitPostfix postfix;
    final MultisetAnalysis multisets;

    /* Example output generated when 'useHandles' is false:
     * pub fn circuit0(workers: usize) -> (DBSPHandle, Catalog) {
     *     let (circuit, catalog) = Runtime::init_circuit(workers, |circuit| {
     *         let mut catalog = Catalog::new();
     *         pub static sourceMap: OnceCell<SourceMap> = ...;
     *         let hash = Some("10293481029348102934");
     *         let (input, handle0) = circuit.add_input_zset::<TestStruct, i32>();
     *         handle0.set_persistent_id(hash);
     *         catalog.register_input_zset(input, handles.0, input0_metadata);
     *         catalog.register_output_zset_persistent(hash, input, output0_metadata);
     *         Ok(catalog)
     *     }).unwrap();
     *     (circuit, catalog)
     * }
     */

    /**
     * Create a visitor which emits rust code for a circuit.
     * @param compiler  Compiler used to compile; used for options and error reporting, for example.
     * @param builder   Emit the output here.
     * @param metadata  Program metadata for the program compiled.
     * @param projectDeclarations Information about global per-circuit structures.
     * @param postfix   Data structures that generate code after the circuit scanning is done.
     * @param multisets Finds the outputs that are sets, which the generated code marks as distinct.
     */
    public ToRustVisitor(DBSPCompiler compiler, IIndentStream builder, ProgramMetadata metadata,
                         ProjectDeclarations projectDeclarations, CircuitPostfix postfix,
                         MultisetAnalysis multisets) {
        super(compiler);
        this.options = compiler.options;
        this.builder = builder;
        this.useHandles = compiler.options.ioOptions.emitHandles;
        this.metadata = metadata;
        this.globalDeclarations = projectDeclarations;
        this.perCircuitDeclarations = new HashSet<>();
        this.innerVisitor = this.createInnerVisitor(builder);
        this.sourcePositionResource = new SourcePositionResource();
        this.postfix = postfix;
        this.multisets = multisets;
    }

    ToRustInnerVisitor createInnerVisitor(IIndentStream builder) {
        return new ToRustInnerVisitor(this.compiler(), builder,
                this.sourcePositionResource, false);
    }

    public ToRustVisitor withPreferHash(boolean preferHash) {
        this.preferHash = preferHash;
        return this;
    }

    String getCircuitName() {
        return this.getCircuit().name;
    }

    void processNode(IDBSPNode node) {
        DBSPOperator op = node.as(DBSPOperator.class);
        if (op != null)
            this.generateOperator(op);
        IDBSPInnerNode inner = node.as(IDBSPInnerNode.class);
        if (inner != null) {
            inner.accept(this.innerVisitor);
            this.builder.newline();
        }
    }

    @Nullable
    RegionAnnotation emitOpenRegion(DBSPOperator operator) {
        if (compiler.options.ioOptions.multiCrates())
            return null;
        RegionAnnotation region = operator.annotations.first(RegionAnnotation.class);
        if (region != null) {
            boolean exists = this.postfix.recordRegion(region);
            if (!exists) {
                this.builder.append("let ")
                        .append(region.asVarName())
                        .append(": RegionName = circuit.create_region_name(")
                        .append(region.getTagQuoted())
                        .append(", ")
                        .append(region.getId())
                        .append(");")
                        .newline();
            }
            this.builder.append("circuit.open_region(")
                    .append(region.asVarName())
                    .append(".clone());")
                    .newline();
        }
        return region;
    }

    void emitCloseRegion(@Nullable RegionAnnotation region) {
        if (region != null) {
            this.builder.newline()
                    .append("circuit.close_region(")
                    .append(region.asVarName())
                    .append(".clone());");
        }
    }

    public void generateOperator(DBSPOperator operator) {
        if (this.compiler.options.ioOptions.verbosity > 1) {
            String str = operator.getNode().toInternalString();
            this.writeComments(str);
        }

        DeclareComparators comparators = new DeclareComparators(this.compiler);
        operator.accept(comparators);
        this.innerVisitor.setOperatorContext(operator);
        for (var decl: comparators.newDeclarations) {
            if (!this.perCircuitDeclarations.contains(decl.getName())) {
                decl.accept(this.innerVisitor);
                this.perCircuitDeclarations.add(decl.getName());
            }
        }
        this.innerVisitor.setOperatorContext(null);

        if (operator.is(DBSPViewDeclarationOperator.class))
            // No output produced for view declarations
            return;

        RegionAnnotation region = this.emitOpenRegion(operator);
        operator.accept(this);
        this.emitCloseRegion(region);
        this.builder.newline();
        if (operator.is(DBSPSimpleOperator.class) &&
                !operator.is(DBSPSinkOperator.class) &&
                this.compiler.options.ioOptions.verbosity > 0) {
            DBSPSimpleOperator simple = operator.to(DBSPSimpleOperator.class);
            this.builder.append("// ")
                    .append(simple.getNodeName(this.preferHash))
                    .append(".inspect(|batch| println!(\"")
                    .append(simple.getNodeName(this.preferHash))
                    .append("={batch:?}\"));")
                    .newline();
        }
    }

    String handleName(DBSPOperator operator) {
        if (this.compiler.options.ioOptions.multiCrates())
            // Handles are (almost) local objects when using multi-crate.
            return "handle";
        String compactName = operator.getCompactName();
        return "handle_" + compactName;
    }

    @Override
    public VisitDecision preorder(DBSPDeclaration decl) {
        decl.item.accept(this.innerVisitor);
        return VisitDecision.STOP;
    }

    /** True if a declaration should local to a circuit */
    boolean declareInside(DBSPDeclaration decl) {
        return decl.item.is(DBSPStaticItem.class) || decl.item.is(DBSPFunctionItem.class);
    }

    public static void registerPreAndPostprocessors(DBSPCompiler compiler, IIndentStream builder) {
        // Scan the input table connectors to discover preprocessor declarations
        // Insert a call to the PreprocessorRegistry for each kind of preprocessor.
        Set<String> preprocessors = compiler.metadata.getPreprocessors();
        Set<String> postprocessors = compiler.metadata.getPostprocessors();
        if (!preprocessors.isEmpty() || !postprocessors.isEmpty()) {
            // Register the factory in one thread on each host of a multi-host setup.
            builder.append("if Runtime::local_worker_offset() == 0 {").increase();
            for (String pre : preprocessors) {
                String normalized = pre.substring(0, 1).toUpperCase(Locale.ENGLISH) + pre.substring(1);
                builder.append("catalog.preprocessor_registry()").newline()
                        .append(".lock().unwrap().register(\"")
                        .append(pre.toLowerCase(Locale.ENGLISH))
                        .append("\", ")
                        .append("Box::new(")
                        .append(normalized)
                        .append("PreprocessorFactory));")
                        .newline();
            }

            for (String post : postprocessors) {
                String normalized = post.substring(0, 1).toUpperCase(Locale.ENGLISH) + post.substring(1);
                builder.append("catalog.postprocessor_registry()").newline()
                        .append(".lock().unwrap().register(\"")
                        .append(post.toLowerCase(Locale.ENGLISH))
                        .append("\", ")
                        .append("Box::new(")
                        .append(normalized)
                        .append("PostprocessorFactory));")
                        .newline();
            }
            builder.decrease().append("}").newline();
        }
    }

    void emitBalancerHints() {
        CircuitPostfix.emitBalancerHints(this.builder, this.postfix.balancerHints);
    }

    @Override
    public VisitDecision preorder(DBSPCircuit circuit) {
        IndentStream signature = new IndentStreamBuilder();
        ToRustInnerVisitor inner = this.createInnerVisitor(signature);

        for (DBSPDeclaration decl : circuit.declarations) {
            if (!this.declareInside(decl) &&
                    !this.globalDeclarations.contains(decl.getName())) {
                this.generateNestedStructs(decl.item, true);
                if (!decl.item.is(DBSPStructItem.class))
                    // If it's a StructItem the previous call already declared it
                    decl.accept(this.innerVisitor);
                this.globalDeclarations.declare(decl.getName());
            }
        }

        this.builder.append("pub fn ")
                .append(circuit.getName());

        if (!this.useHandles) {
            signature.append("Catalog");
        } else {
            signature.append("(").increase();
            for (IInputOperator input: circuit.sourceOperators.values()) {
                DBSPType type = input.getHandleType();
                type.accept(inner);
                signature.append(",").newline();
            }
            for (DBSPViewBaseOperator output: circuit.sinkOperators.values()) {
                DBSPType outputType = output.input().outputType();
                signature.append("OutputHandle<SpineSnapshot<");
                outputType.accept(inner);
                signature.append(">>,").newline();
            }
            signature.decrease().append(")");
        }

        this.builder
                .append("(cconf: CircuitConfig) -> Result<(DBSPHandle, ")
                .append(signature.toString())
                .append("), Error> {")
                .increase();
        if (!this.compiler.options.languageOptions.incrementalize) {
                this.builder
                        .append("let cconf = cconf.with_step_size(StepSize::FullSteps);")
                        .newline();
        }
        this.builder
                .append("let (mut circuit, streams) = Runtime::init_circuit(cconf, |circuit| {")
                .increase();
        if (!this.useHandles)
            this.builder.append("let mut catalog = Catalog::new();").newline();

        // Collect all source positions
        CircuitVisitor collector = new CollectSourcePositions(this.compiler, this.sourcePositionResource)
                .getCircuitVisitor(true);
        collector.apply(circuit);
        if (!this.sourcePositionResource.isEmpty()) {
            SourcePositionResource.generateDeclaration(this.builder, this.getCircuitName());
            this.sourcePositionResource.generateInitializer(this.builder, this.getCircuitName());
            SourcePositionResource.generateReference(
                    this.builder, CircuitWriter.SOURCE_MAP_VARIABLE_NAME, this.getCircuitName());
        }

        registerPreAndPostprocessors(this.compiler, this.builder);

        for (DBSPDeclaration decl: circuit.declarations) {
            if (this.declareInside(decl)) {
                this.generateNestedStructs(decl.item, false);
                decl.accept(this);
            }
        }
        this.builder.newline().newline();

        // Process sources first
        for (DBSPOperator node : circuit.getAllOperators())
            if (node.is(DBSPSourceBaseOperator.class))
                this.processNode(node);

        for (DBSPOperator node : circuit.getAllOperators())
            if (!node.is(DBSPSourceBaseOperator.class))
                this.processNode(node);

        if (!this.useHandles)
            this.builder.append("Ok(catalog)");
        else {
            this.builder.append("Ok((");
            for (IInputOperator operator: circuit.sourceOperators.values())
                this.builder.append(this.handleName(operator.asOperator())).append(".clone(), ");
            for (DBSPSinkOperator operator: circuit.sinkOperators.values())
                this.builder.append(this.handleName(operator)).append(".clone(), ");
            this.builder.append("))");
        }
        this.builder.newline()
                .decrease()
                .append("})?;")
                .newline();

        // Balancer hints must be invoked after circuit construction is completed.
        this.emitBalancerHints();

        this.builder
                .append("Ok((circuit, streams))")
                .newline()
                .decrease()
                .append("}")
                .newline();
        return VisitDecision.STOP;
    }

    String getInputName(DBSPOperator operator, int input) {
        if (this.preferHash)
            return "i" + input;
        else
            return operator.inputs.get(input).getName(false);
    }

    @Override
    public VisitDecision preorder(DBSPNestedOperator operator) {
        boolean recursive = operator.hasAnnotation(a -> a.is(Recursive.class));
        if (!recursive)
            throw new InternalCompilerError("NestedOperator not recursive");

        this.builder.append("let (");
        for (int i = 0; i < operator.outputCount(); i++) {
            OutputPort port = operator.internalOutputs.get(i);
            if (port == null)
                this.builder.append("_, ");
            else
                this.builder.append(port.getName(this.preferHash)).append(", ");
        }
        this.builder.append(") = ")
                .append("circuit.recursive(|circuit, (");
        for (int i = 0; i < operator.outputCount(); i++) {
            ProgramIdentifier view = operator.outputViews.get(i);
            DBSPViewDeclarationOperator decl = operator.declarationByName.get(view);
            if (decl != null) {
                this.builder.append(decl.getNodeName(this.preferHash)).append(", ");
            } else {
                // view is not really recursive.
                if (operator.internalOutputs.get(i) != null) {
                    // It is not used in recursion,
                    // but it must be an output of the recursive component, and we
                    // want to assign it a persistent ID.
                    this.builder.append("unused_").append(i).append(", ");
                } else {
                    // This output doesn't even exist
                    this.builder.append("_, ");
                }
            }
        }
        this.builder.append("): (");
        this.innerVisitor.setOperatorContext(operator);
        for (int i = 0; i < operator.outputCount(); i++) {
            if (operator.internalOutputs.get(i) == null) {
                this.builder.append("()").append(", ");
            } else {
                // The streams produced inside the nested circuit
                DBSPType streamType = operator.internalOutputs.get(i).streamType(1);
                streamType.accept(this.innerVisitor);
                this.builder.append(", ");
            }
        }
        this.innerVisitor.setOperatorContext(null);
        this.builder.append(")| {").increase();

        // Name the recursive streams before the operators of the scope are created.
        // An operator that maintains state over a stream copies that stream's
        // persistent id when it is constructed, so a name assigned later (after the
        // subcircuit is constructed) would leave the integrals over the recursive
        // streams without an id, and checkpointing the circuit would fail.
        for (int i = 0; i < operator.outputCount(); i++) {
            ProgramIdentifier view = operator.outputViews.get(i);
            DBSPViewDeclarationOperator decl = operator.declarationByName.get(view);
            OutputPort port = operator.internalOutputs.get(i);
            if (decl != null) {
                this.computeHash(decl);
                this.tagStream(decl);
            } else if (port != null) {
                this.builder.append("let hash = ");
                HashString hash = OperatorHash.getHash(port.operator, true);
                if (hash == null) {
                    this.builder.append("None;").newline();
                } else {
                    this.builder.append("Some(concat!(")
                            .append(hash.toQuotedString())
                            .append(", \".delay\"));")
                            .newline();
                }
                this.builder
                        .append("unused_")
                        .append(i)
                        .append(".set_persistent_id(hash);");
            }
            this.builder.newline();
        }

        for (IDBSPNode node : operator.getAllOperators())
            this.processNode(node);

        this.builder.append("Ok((");
        for (int i = 0; i < operator.outputCount(); i++) {
            OutputPort port = operator.internalOutputs.get(i);
            if (port != null)
                this.builder.append(port.getName(this.preferHash));
            else
                this.builder.append("()");
            this.builder.append(", ");
        }
        this.builder.append("))").newline()
                .decrease()
                .append("}).unwrap();")
                .newline();
        for (int i = 0; i < operator.outputCount(); i++) {
            OutputPort port = operator.internalOutputs.get(i);
            if (port != null) {
                this.computeExportedHash(port.operator);
                this.tagStream(port.operator.to(DBSPSimpleOperator.class));
            }
        }

        return VisitDecision.STOP;
    }

    /** Remove connectors property from a json tree. */
    JsonNode stripConnectors(JsonNode json) {
        if (!json.isObject())
            return json;
        ObjectNode j = (ObjectNode) json;
        ObjectNode props = (ObjectNode) j.get("properties");
        if (props != null)
            props.remove("connectors");
        return json;
    }

    /** Remove the source positions of the properties from a json tree. */
    JsonNode stripPositions(JsonNode json) {
        if (!json.isObject())
            return json;
        ObjectNode j = (ObjectNode) json;
        ObjectNode props = (ObjectNode) j.get("properties");
        if (props == null)
            return json;
        for (JsonNode property: props) {
            ObjectNode value = (ObjectNode) property;
            value.remove("key_position");
            value.remove("value_position");
        }
        return json;
    }

    public static class FindNestedStructs extends InnerVisitor {
        final List<DBSPStructItem> structs;
        final Set<String> found = new HashSet<>();

        /** Create a visitor to find struct types; deposit an item for each type found in 'result' */
        public FindNestedStructs(DBSPCompiler compiler, List<DBSPStructItem> result) {
            super(compiler);
            this.structs = result;
        }

        @Override
        public VisitDecision preorder(DBSPStructItem item) {
            this.structs.add(item);
            return VisitDecision.CONTINUE;
        }

        @Override
        public void postorder(DBSPTypeStruct struct) {
            // Scan in postorder; structs cannot be mutually recursive, so this will
            // build a topological order of sorts (at least for the root struct)
            if (this.found.contains(struct.hashName))
                return;
            this.structs.add(new DBSPStructItem(struct, null));
            this.found.add(struct.hashName);
        }
    }

    final Set<String> structsGenerated = new HashSet<>();

    void generateStructItem(DBSPStructItem item) {
        if (this.structsGenerated.contains(item.getName()))
            return;
        item.accept(this.innerVisitor);
        this.structsGenerated.add(item.getName());
    }

    void generateNestedStructs(IDBSPInnerNode node, boolean global) {
        List<DBSPStructItem> structs = new ArrayList<>();
        FindNestedStructs fn = new FindNestedStructs(this.compiler, structs);
        fn.apply(node);
        DBSPStructItem item = node.as(DBSPStructItem.class);
        if (item != null && item.metadata != null) {
            // Discover structs used in the metadata
            for (int i = 0; i < item.metadata.getColumnCount(); i++) {
                InputColumnMetadata meta = item.metadata.getColumnMetadata(i);
                if (meta.defaultValue != null)
                    fn.apply(meta.defaultValue);
                if (meta.lateness != null)
                    fn.apply(meta.lateness);
            }
        }

        for (DBSPStructItem found: structs) {
            if (!global || !this.globalDeclarations.contains(found.getName())) {
                this.generateStructItem(found);
            }
        }
    }

    /** Emit the call to the function associated with the operator, including the open parens */
    void operationCall(DBSPSimpleOperator operator) {
        this.builder.append(operator.operation);
        if (operator.is(IContainsIntegrator.class) &&
                !operator.is(DBSPJoinBaseOperator.class) &&
                !operator.is(DBSPAntiJoinOperator.class) &&
                !operator.is(DBSPIntegrateOperator.class)) {
            this.builder.append("_persistent(hash, ");
        } else {
            this.builder.append("(");
        }
    }

    /** Emit the code to tag the output stream */
    void tagStream(DBSPOperator operator) {
        this.builder.newline()
                .append(operator.getNodeName(this.preferHash))
                .append(".set_persistent_id(hash);");
    }

    /** Emit the id of a stream that leaves a recursive circuit.
     *
     * <p>It must not be the operator's own id: that id already names the stream
     * inside the scope, and the two are separate streams whose operators keep
     * separate state.  Sharing it makes an inner trace and an outer one write
     * the same file, and whichever restores second reads a batch that was
     * written with the other's layout. */
    void computeExportedHash(DBSPOperator operator) {
        if (this.preferHash)
            return;
        this.builder.append("let hash = ");
        HashString hash = OperatorHash.getHash(operator, true);
        if (hash == null) {
            this.builder.append("None;").newline();
        } else {
            this.builder.append("Some(concat!(")
                    .append(hash.toQuotedString())
                    .append(", \".export\"));")
                    .newline();
        }
    }

    void computeHash(DBSPOperator operator) {
        if (this.preferHash)
            // Hash is received as an argument
            return;
        this.builder.append("let hash = ");
        HashString hash = OperatorHash.getHash(operator, true);
        if (hash == null) {
            this.builder.append("None;").newline();
        } else {
            this.builder.append("Some(")
                    .append(hash.toQuotedString())
                    .append(");")
                    .newline();
        }
    }

    @Override
    public VisitDecision preorder(DBSPDeltaOperator delta) {
        this.computeHash(delta);
        this.builder.append("let ")
                .append(delta.getNodeName(this.preferHash))
                .append(" = ")
                .append(this.getInputName(delta, 0))
                .append(".delta0(circuit)")
                .append(this.markDistinct(delta))
                .append(";");
        this.tagStream(delta);
        return VisitDecision.STOP;
    }

    void registerTable(DBSPSourceMultisetOperator operator, DBSPOperator materialized) {
        // Register a table.  If the table is materialized and has lateness,
        // the "materialized" operator may actually be the controlled filter following the table.
        // In other cases, materialized == operator.
        // The "materialized" operator's output stream is used to build the integral that serves the table contents,
        // and that integral should not contain the late values.
        // Note that this is never a problem for SourceMapOperators with lateness, due to the
        // nature of the circuits synthesized for them.
        this.builder.newline();
        var item = new DBSPStructItem(operator.originalRowType, operator.metadata);
        this.generateNestedStructs(item, false);

        String registerFunction = operator.metadata.materialized ?
                "register_materialized_input_zset" : "register_input_zset";
        this.builder.append("catalog.")
                .append(registerFunction)
                .append("::<_, ");
        IHasSchema tableDescription = this.metadata.getTableDescription(operator.tableName);
        JsonNode j = tableDescription.asJson(true);
        j = this.stripConnectors(j);
        j = this.stripPositions(j);
        DBSPStrLiteral json = new DBSPStrLiteral(j.toString(), true);
        operator.originalRowType.accept(this.innerVisitor);
        this.builder.append(">(").increase()
                .append(materialized.getOutput(0).getName(this.preferHash))
                .append(".clone(),").newline()
                .append(this.handleName(operator))
                .append(".clone(),").newline();
        json.accept(this.innerVisitor);
        this.innerVisitor.setOperatorContext(null);
        this.builder.newline().decrease().append(");");
    }

    @Override
    public VisitDecision preorder(DBSPSourceMultisetOperator operator) {
        this.computeHash(operator);
        this.writeComments(operator)
                .append("let (")
                .append(operator.getNodeName(this.preferHash))
                .append(", ")
                .append(this.handleName(operator))
                .append(") = circuit.add_input_zset::<");

        DBSPTypeZSet zsetType = operator.getType().to(DBSPTypeZSet.class);
        this.innerVisitor.setOperatorContext(operator);
        zsetType.elementType.accept(this.innerVisitor);
        this.builder.append(">();");
        if (this.options.ioOptions.sqlNames) {
            this.builder.newline()
                    .append("let ")
                    .append(operator.tableName.name())
                    .append(" = &")
                    .append(operator.getNodeName(this.preferHash))
                    .append(";");
        }
        this.tagStream(operator);
        if (!this.useHandles) {
            if (!this.postfix.has(operator)) {
                this.registerTable(operator, operator);
            }
        }
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPViewDeclarationOperator operator) {
        // No output produced
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPSourceMapOperator operator) {
        this.computeHash(operator.asOperator());
        DBSPTypeStruct type = operator.getOriginalRowType();
        DBSPTypeStruct keyStructType = operator.getKeyStructType(
                new ProgramIdentifier(operator.getOriginalRowType().hashName + "_key", false));
        DBSPTypeStruct upsertStruct = operator.getStructUpsertType(
                new ProgramIdentifier(operator.getOriginalRowType().hashName + "_upsert", false));
        this.writeComments(operator.asOperator())
                .append("let (")
                .append(operator.asOperator().getNodeName(this.preferHash))
                .append(", ")
                .append(this.handleName(operator.asOperator()))
                .append(") = circuit.add_input_map_persistent::<");

        DBSPTypeIndexedZSet ix = ((IInputMapOperator) operator).getOutputIndexedZSetType();
        this.innerVisitor.setOperatorContext(operator.asOperator());
        ix.keyType.accept(this.innerVisitor);
        this.builder.append(", ");
        ix.elementType.accept(this.innerVisitor);
        this.builder.append(", ");
        DBSPType upsertTuple = upsertStruct.toTupleDeep();
        upsertTuple.accept(this.innerVisitor);
        this.builder.append(", _>(hash, ").increase();
        {
            // Upsert update function
            this.builder.append("Box::new(|updated: &mut ");
            type.toTupleDeep().accept(this.innerVisitor);
            this.builder.append(", changes: &");
            upsertStruct.toTupleDeep().accept(this.innerVisitor);
            this.builder.append("| {").increase();
            int index = 0;
            for (DBSPTypeStruct.Field field: upsertStruct.fields.values()) {
                String name = field.getSanitizedName();
                if (!keyStructType.hasField(field.name)) {
                    this.builder.append("if let Some(")
                            .append(name)
                            .append(") = &changes.")
                            .append(index)
                            .append(" { ")
                            .append("updated.")
                            .append(index)
                            .append(" = ")
                            .append(name)
                            .append(".clone(); }")
                            .newline();
                }
                index++;
            }
            this.builder.decrease().append("})");
        }
        this.builder.decrease().append(");").newline();
        this.tagStream(operator.asOperator());
        this.builder.newline();
        this.emitSourceMapPostfix(operator);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPInputMapWithWaterlineOperator operator) {
        this.computeHash(operator.asOperator());
        DBSPTypeStruct type = operator.getOriginalRowType();
        DBSPTypeStruct keyStructType = operator.getKeyStructType(
                new ProgramIdentifier(operator.getOriginalRowType().hashName + "_key", false));
        DBSPTypeStruct upsertStruct = operator.getStructUpsertType(
                new ProgramIdentifier(operator.getOriginalRowType().hashName + "_upsert", false));
        this.writeComments(operator.asOperator());
        this.builder.append("let (")
                .append(operator.getOutput(0).getName(this.preferHash))
                .append(",")
                .append(operator.getOutput(1).getName(this.preferHash))
                .append(",")
                .append(operator.getOutput(2).getName(this.preferHash))
                .append(",")
                .append(this.handleName(operator.asOperator()))
                .append(") = circuit.add_input_map_with_waterline_persistent");

        this.builder.append("(hash, ").increase();
        {
            // Upsert update function
            this.builder.append("Box::new(|updated: &mut ");
            type.toTupleDeep().accept(this.innerVisitor);
            this.builder.append(", changes: &");
            upsertStruct.toTupleDeep().accept(this.innerVisitor);
            this.builder.append("| {");
            int index = 0;
            for (DBSPTypeStruct.Field field: upsertStruct.fields.values()) {
                String name = field.getSanitizedName();
                if (!keyStructType.hasField(field.name)) {
                    this.builder.append("if let Some(")
                            .append(name)
                            .append(") = &changes.")
                            .append(index)
                            .append(" { ")
                            .append("updated.")
                            .append(index)
                            .append(" = ")
                            .append(name)
                            .append(".clone(); }")
                            .newline();
                }
                index++;
            }
            this.builder.append("})");
        }
        this.builder.append(", ");
        operator.initializer.accept(this.innerVisitor);
        this.builder.append(", ");
        operator.timestamp.accept(this.innerVisitor);
        this.builder.append(", ");
        operator.lub.accept(this.innerVisitor);
        this.builder.append(", ");
        operator.filter.accept(this.innerVisitor);
        this.builder.append(", ");
        operator.keyFilter.accept(this.innerVisitor);
        this.builder.append(", ");
        operator.error.accept(this.innerVisitor);
        this.builder.append(", ");
        operator.keyError.accept(this.innerVisitor);
        this.builder.decrease().append(");").newline();
        this.builder.newline()
                .append(operator.getOutput(0).getName(this.preferHash))
                .append(".set_persistent_id(hash);");
        this.builder.newline();
        return this.emitSourceMapPostfix(operator);
    }

    @Override
    public VisitDecision preorder(DBSPSourceLazyMapOperator operator) {
        this.computeHash(operator);
        DBSPTypeIndexedZSet ix = operator.getOutputIndexedZSetType();
        this.writeComments(operator)
                .append("let (")
                .append(operator.getNodeName(this.preferHash))
                .append(", ")
                .append(this.handleName(operator))
                .append(") = circuit.add_lazy_input_map_persistent::<");
        this.innerVisitor.setOperatorContext(operator);
        ix.keyType.accept(this.innerVisitor);
        this.builder.append(", ");
        ix.elementType.accept(this.innerVisitor);
        this.builder.append(">(hash);").newline();
        this.tagStream(operator);
        this.builder.newline();

        DBSPTypeStruct keyStructType = operator.getKeyStructType(
                new ProgramIdentifier(operator.getOriginalRowType().hashName + "_key", false));
        DBSPTypeStruct upsertStruct = operator.getStructUpsertType(
                new ProgramIdentifier(operator.getOriginalRowType().hashName + "_upsert", false));
        DBSPStrLiteral json = this.emitSourceMapPrologue(operator, keyStructType, upsertStruct);
        if (json != null) {
            // A lazy table is always materialized: the map keeps the integral that it
            // resolves against, and the catalog reads that one.
            this.builder.append("catalog.register_lazy_materialized_input_map::<");
            keyStructType.toTuple().accept(this.innerVisitor);
            this.builder.append(", ");
            keyStructType.accept(this.innerVisitor);
            this.builder.append(", ");
            ix.elementType.accept(this.innerVisitor);
            this.builder.append(", ");
            operator.getOriginalRowType().accept(this.innerVisitor);
            this.builder.append(", _>(").increase()
                    .append(operator.getOutput(operator.getDataOutputIndex()).getName(this.preferHash))
                    .append(".clone(),").newline()
                    .append(this.handleName(operator))
                    .append(".clone(),").newline();
            CanonicalForm cf = new CanonicalForm(this.compiler);
            DBSPExpression key = cf.apply(operator.getKeyFunc()).to(DBSPExpression.class);
            key.accept(this.innerVisitor);
            this.builder.append(",").newline();
            json.accept(this.innerVisitor);
            this.builder.newline().decrease().append(");")
                    .newline();
        }
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    /** Emit what an input map needs before the catalog registers it: the binding of the
     * table's SQL name and, unless the circuit uses handles, the structs of the table's
     * rows, keys, and updates.  Return the table's description for the catalog, or null
     * if the circuit uses handles and registers nothing. */
    @Nullable
    private DBSPStrLiteral emitSourceMapPrologue(
            IInputMapOperator operator, DBSPTypeStruct keyStructType, DBSPTypeStruct upsertStruct) {
        if (this.options.ioOptions.sqlNames) {
            this.builder.append("let ")
                    .append(operator.getTableName().name())
                    .append(" = &")
                    .append(operator.asOperator().getNodeName(this.preferHash))
                    .append(";")
                    .newline();
        }
        if (this.useHandles)
            return null;

        this.generateNestedStructs(new DBSPStructItem(operator.getOriginalRowType(), operator.getMetadata()), false);
        this.generateNestedStructs(new DBSPStructItem(keyStructType, null), false);
        this.generateNestedStructs(new DBSPStructItem(upsertStruct, operator.getMetadata()), false);

        IHasSchema tableDescription = this.metadata.getTableDescription(operator.getTableName());
        JsonNode j = tableDescription.asJson(true);
        j = this.stripConnectors(j);
        j = this.stripPositions(j);
        return new DBSPStrLiteral(j.toString(), true);
    }

    private VisitDecision emitSourceMapPostfix(IInputMapOperator operator) {
        DBSPTypeStruct keyStructType = operator.getKeyStructType(
                new ProgramIdentifier(operator.getOriginalRowType().hashName + "_key", false));
        DBSPTypeStruct upsertStruct = operator.getStructUpsertType(
                new ProgramIdentifier(operator.getOriginalRowType().hashName + "_upsert", false));
        DBSPStrLiteral json = this.emitSourceMapPrologue(operator, keyStructType, upsertStruct);
        if (json != null) {
            // Check if any of the primary keys columns has a LATENESS annotation
            boolean keyWithLateness = false;
            boolean hasPrimaryKeys = !operator.getMetadata().getPrimaryKeys().isEmpty();
            for (var key: operator.getMetadata().getPrimaryKeys()) {
                if (key.lateness != null) {
                    keyWithLateness = true;
                    break;
                }
            }

            // If a table has a PK, always register it using register_materialized_input_map
            // (instead of register_input_map) even if it doesn't have a materialized  attribute,
            // EXCEPT if it has a PK column with LATENESS, in which case still use register_input_map.
            String registerFunction =
                    (operator.getMetadata().materialized || (hasPrimaryKeys && !keyWithLateness)) ?
                    "register_materialized_input_map" : "register_input_map";
            this.builder.append("catalog.")
                    .append(registerFunction)
                    .append("::<");
            keyStructType.toTuple().accept(this.innerVisitor);
            this.builder.append(", ");
            keyStructType.accept(this.innerVisitor);
            this.builder.append(", ");
            operator.getOutputIndexedZSetType().elementType.accept(this.innerVisitor);
            this.builder.append(", ");
            operator.getOriginalRowType().accept(this.innerVisitor);
            this.builder.append(", ");
            upsertStruct.toTupleDeep().accept(this.innerVisitor);
            this.builder.append(", ");
            upsertStruct.accept(this.innerVisitor);
            this.builder.append(", _, _>(").increase()
                    .append(operator.asOperator().getOutput(operator.getDataOutputIndex()).getName(this.preferHash))
                    .append(".clone(),").newline()
                    .append(this.handleName(operator.asOperator()))
                    .append(".clone(),").newline();

            CanonicalForm cf = new CanonicalForm(this.compiler);
            DBSPExpression key = operator.getKeyFunc();
            key = cf.apply(key).to(DBSPExpression.class);
            key.accept(this.innerVisitor);
            this.builder.append(",").newline();
            DBSPExpression update = operator.getUpdateKeyFunc(upsertStruct);
            update = cf.apply(update).to(DBSPExpression.class);
            update.accept(this.innerVisitor);
            this.builder.append(",").newline();
            json.accept(this.innerVisitor);
            this.builder.newline().decrease().append(");")
                    .newline();
        }
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    public DBSPType streamType(DBSPSimpleOperator operator) {
        return operator.outputStreamType(0, this.nesting());
    }

    @Override
    public VisitDecision preorder(DBSPDistinctOperator operator) {
        this.computeHash(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        this.innerVisitor.setOperatorContext(operator);
        streamType.accept(this.innerVisitor);
        this.innerVisitor.setOperatorContext(null);
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".")
                .append(operator.operation)
                .append("()")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPPositiveOperator operator) {
        this.computeHash(operator);
        // No "persistent" version
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        this.innerVisitor.setOperatorContext(operator);
        streamType.accept(this.innerVisitor);
        this.innerVisitor.setOperatorContext(null);
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".")
                .append(operator.operation)
                .append("();");
        this.tagStream(operator);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPControlledKeyFilterOperator operator) {
        this.computeHash(operator);
        this.builder.append("let (")
                .append(operator.getOutput(0).getName(this.preferHash))
                .append(",")
                .append(operator.getOutput(1).getName(this.preferHash))
                .append("): (");
        int nesting = this.nesting();
        DBSPType streamType = operator.outputStreamType(0, nesting);
        this.innerVisitor.setOperatorContext(operator);
        streamType.accept(this.innerVisitor);
        this.builder.append(", ");
        streamType = operator.outputStreamType(1, nesting);
        streamType.accept(this.innerVisitor);
        this.builder.append(") = ")
                .append(this.getInputName(operator, 0))
                .append(".")
                .append(operator.operation)
                .append("(&")
                .append(this.getInputName(operator, 1))
                .append(", ");
        operator.function.accept(this.innerVisitor);
        this.builder.append(", ");
        operator.error.accept(this.innerVisitor);
        this.innerVisitor.setOperatorContext(null);
        this.builder.append(");");
        this.builder.newline()
                .append(operator.getOutput(0).getName(this.preferHash))
                .append(".set_persistent_id(hash);");
        if (!this.useHandles) {
            if (this.postfix.hasRight(operator)) {
                // Materialize now; otherwise, materialize at the ControlledFilter operator
                DBSPSourceMultisetOperator table = this.postfix.getLeft(operator);
                this.registerTable(table, operator);
            }
        }
        return VisitDecision.STOP;
    }

    VisitDecision retainOperator(DBSPBinaryOperator operator) {
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash));
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0));

        this.builder.append(".");
        this.operationCall(operator);
        this.innerVisitor.setOperatorContext(operator);
        this.builder.append("&")
                .append(this.getInputName(operator, 1))
                // FIXME: temporary workaround until the compiler learns about TypedBox
                .append(".apply(|bound| TypedBox::<_, DynData>::new(bound.clone()))")
                .append(", ");
        operator.getFunction().accept(this.innerVisitor);
        this.innerVisitor.setOperatorContext(null);
        this.builder.append(");");
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPWeightValidatorOperator operator) {
        this.computeHash(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".integral_weight_validator(")
                .append(Utilities.doubleQuote(operator.message, true))
                .append(");");
        this.tagStream(operator);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPIntegrateTraceRetainKeysOperator operator) {
        return this.retainOperator(operator);
    }

    @Override
    public VisitDecision preorder(DBSPIntegrateTraceRetainValuesOperator operator) {
        return this.retainOperator(operator);
    }

    @Override
    public VisitDecision preorder(DBSPIntegrateTraceRetainNValuesOperator operator) {
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash));
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0));

        this.builder.append(".");
        this.operationCall(operator);
        this.innerVisitor.setOperatorContext(operator);
        this.builder.append("&")
                .append(this.getInputName(operator, 1))
                // FIXME: temporary workaround until the compiler learns about TypedBox
                .append(".apply(|bound| TypedBox::<_, DynData>::new(bound.clone()))")
                .append(", ");
        operator.getFunction().accept(this.innerVisitor);
        this.builder.append(", ")
                .append(operator.n);
        this.builder.append(");");
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPWindowOperator operator) {
        this.computeHash(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".")
                .append(operator.operation)
                .append("((")
                .append(operator.lowerInclusive)
                .append(", ")
                .append(operator.upperInclusive)
                .append("), &")
                .append(this.getInputName(operator, 1))
                .append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPWaterlineOperator operator) {
        this.computeHash(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        this.innerVisitor.setOperatorContext(operator);
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".")
                .append(operator.operation)
                .append("_persistent(hash, ");
        // This part is different from a standard operator.
        operator.init.accept(this.innerVisitor);
        this.builder.append(", ");
        operator.extractTs.accept(this.innerVisitor);
        this.builder.append(", ");
        operator.getFunction().accept(this.innerVisitor);
        this.innerVisitor.setOperatorContext(null);
        // FIXME: temporary fix until the compiler learns about `TypedBox` type.
        this.builder.append(").inner_typed();");
        this.tagStream(operator);
        return VisitDecision.STOP;
    }

    private void appendIndexKeys(DBSPSinkOperator operator) {
        Utilities.enforce(operator.isIndex());
        DBSPTypeRawTuple raw = operator.originalRowType.to(DBSPTypeRawTuple.class);
        Utilities.enforce(raw.size() == 2);
        DBSPTypeStruct keyStruct = raw.tupFields[0].to(DBSPTypeStruct.class);
        boolean first = true;
        this.builder.append("&[");
        for (Iterator<ProgramIdentifier> it = keyStruct.getFieldNames(); it.hasNext(); ) {
            ProgramIdentifier field = it.next();
            if (!first)
                this.builder.append(",");
            first = false;
            this.builder.append(Utilities.doubleQuote(field.toString(), true))
                    .append(".to_string()");
        }
        this.builder.append("]");
    }

    @Override
    public VisitDecision preorder(DBSPSinkOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        if (!this.useHandles) {
            /*
               Catalog registration API:
               - `register_output_zset_persistent` - a non-materialized view.
               - `register_index_persistent` - an index of a non-materialized view; keeps no integral.
               - `register_materialized_output_zset_persistent` - a materialized view without indexes.
               - `register_materialized_output_map_persistent` - a materialized view together with
                  its first index; the two share one integral.
               - `register_materialized_index_persistent` - every other index of a materialized view;
                  each keeps its own integral so that a connector can request a snapshot through
                  any index.
             */

            final DBSPType type = operator.originalRowType;
            this.generateNestedStructs(type, false);
            if (operator.isIndex()) {
                ViewAndIndexes indexes = this.indexes.get(operator.query);
                Utilities.enforce(indexes != null);
                boolean viewMaterialized =
                        indexes.getView().metadata.viewKind == SqlCreateView.ViewKind.MATERIALIZED;
                boolean registerAsMap = viewMaterialized && indexes.firstIndex() == operator;
                String registerFunction;
                if (registerAsMap)
                    registerFunction = "register_materialized_output_map_persistent";
                else if (viewMaterialized)
                    registerFunction = "register_materialized_index_persistent";
                else
                    registerFunction = "register_index_persistent";
                this.writeComments(operator);
                DBSPTypeRawTuple raw = operator.originalRowType.to(DBSPTypeRawTuple.class);
                Utilities.enforce(raw.size() == 2);

                this.builder.append("catalog.")
                        .append(registerFunction)
                        .append("::<").increase();
                operator.getOutputIndexedZSetType().keyType.accept(this.innerVisitor);
                this.builder.append(",").newline();
                raw.tupFields[0].accept(this.innerVisitor);
                this.builder.append(",").newline();
                operator.getOutputIndexedZSetType().elementType.accept(this.innerVisitor);
                this.builder.append(",").newline();
                raw.tupFields[1].accept(this.innerVisitor);
                this.builder.decrease().append(">");
                this.builder.append("(").increase().append("hash,").newline()
                        .append(this.getInputName(operator, 0))
                        .append(".clone(),").newline();
                if (registerAsMap) {
                    this.builder.append("Some(SqlIdentifier::from(")
                            .append(Utilities.doubleQuote(operator.viewName.toString(), true))
                            .append(")),").newline();
                    // schema
                    IHasSchema description = this.metadata.getViewDescription(indexes.getView().viewName);
                    JsonNode j = description.asJson(true);
                    j = this.stripConnectors(j);
                    j = this.stripPositions(j);
                    DBSPStrLiteral schemaJson = new DBSPStrLiteral(j.toString(), true);
                    schemaJson.accept(this.innerVisitor);
                    this.builder.append(",").newline();
                } else {
                    this.builder.append("&SqlIdentifier::from(")
                            .append(Utilities.doubleQuote(operator.viewName.toString(), true))
                            .append("),").newline();
                    this.builder.append("& SqlIdentifier::from(")
                            .append(Utilities.doubleQuote(operator.query, true))
                            .append("),")
                            .newline();
                }
                this.appendIndexKeys(operator);
                this.builder.decrease().newline().append(");")
                        .newline();
            } else {
                // Regular view
                ViewAndIndexes indexes = this.indexes.get(operator.viewName.name());
                if (indexes.isEmpty() || operator.metadata.viewKind != SqlCreateView.ViewKind.MATERIALIZED) {
                    // Materialized views with indexes are not emitted at all
                    this.writeComments(operator);
                    IHasSchema description = this.metadata.getViewDescription(operator.viewName);
                    JsonNode j = description.asJson(true);
                    j = this.stripConnectors(j);
                    j = this.stripPositions(j);
                    DBSPStrLiteral schemaJson = new DBSPStrLiteral(j.toString(), true);

                    String registerFunction = switch (operator.metadata.viewKind) {
                        case MATERIALIZED -> "register_materialized_output_zset_persistent";
                        case LOCAL -> throw new InternalCompilerError("Sink operator for local view " + operator);
                        case STANDARD -> "register_output_zset_persistent";
                    };
                    this.builder.append("catalog.")
                            .append(registerFunction)
                            .append("::<_, ");
                    operator.originalRowType.accept(this.innerVisitor);
                    this.builder.append(">(").increase().append("hash,")
                            .newline()
                            .append(this.getInputName(operator, 0))
                            .append(".clone()")
                            .append(",\n");
                    schemaJson.accept(this.innerVisitor);
                    this.builder.decrease().newline().append(");")
                            .newline();
                }
            }
            if (this.options.ioOptions.sqlNames) {
                this.builder.append("let ")
                        .append(operator.viewName.name())
                        .append(" = &")
                        .append(this.getInputName(operator, 0))
                        .append(";")
                        .newline();
            }
        } else {
            // no handles
            this.builder.append("let ")
                    .append(this.handleName(operator))
                    .append(" = ")
                    .append(this.getInputName(operator, 0))
                    .append(".accumulate_output");
            if (this.preferHash) {
                this.builder.append("();").newline();
            } else {
                this.builder.append("_persistent(hash);").newline();
            }
        }
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPSimpleOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ");
        if (!operator.inputs.isEmpty())
            this.builder.append(this.getInputName(operator, 0))
                    .append(".");
        this.operationCall(operator);
        if (operator.function != null)
            this.builder.increase();
        for (int i = 1; i < operator.inputs.size(); i++) {
            if (i > 1)
                this.builder.append(",");
            this.builder.append("&")
                    .append(this.getInputName(operator, i));
        }
        if (operator.function != null) {
            if (operator.inputs.size() > 1)
                this.builder.append(", ");
            operator.function.accept(this.innerVisitor);
            this.builder.newline().decrease();
        }
        this.innerVisitor.setOperatorContext(null);
        this.builder.append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPChainAggregateOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        this.innerVisitor.setOperatorContext(operator);
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".");
        this.operationCall(operator);
        this.builder.increase();
        operator.init.accept(this.innerVisitor);
        this.builder.append(",").newline();
        operator.getFunction().accept(this.innerVisitor);
        this.innerVisitor.setOperatorContext(null);
        this.builder.newline().decrease().append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.innerVisitor.setOperatorContext(null);
        this.tagStream(operator);
        return VisitDecision.STOP;
    }

    DBSPClosureExpression generateEqualityComparison(DBSPExpression comparator) {
        CalciteObject node = comparator.getNode();
        DBSPExpression result = new DBSPBoolLiteral(true);
        DBSPComparatorExpression comp = comparator.to(DBSPComparatorExpression.class);
        DBSPType type = comp.comparedValueType().ref();
        DBSPVariablePath left = type.var();
        DBSPVariablePath right = type.var();
        while (comparator.is(DBSPFieldComparatorExpression.class)) {
            DBSPFieldComparatorExpression fc = comparator.to(DBSPFieldComparatorExpression.class);
            DBSPExpression eq = new DBSPBinaryExpression(node, new DBSPTypeBool(node, false),
                    DBSPOpcode.IS_DISTINCT, left.deref().field(fc.fieldNo), right.deref().field(fc.fieldNo)).not();
            result = new DBSPBinaryExpression(node, eq.getType(), DBSPOpcode.AND, result, eq);
            comparator = fc.source;
        }
        DBSPExpression closure = result.closure(left, right);
        CanonicalForm form = new CanonicalForm(this.compiler);
        return form.apply(closure).to(DBSPClosureExpression.class);
    }

    @Override
    public VisitDecision preorder(DBSPIndexedTopKOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPExpression comparator = operator.getFunction();
        String streamOperation = switch (operator.numbering) {
            case ROW_NUMBER -> "topk_row_number_custom_order";
            case RANK -> "topk_rank_custom_order";
            case DENSE_RANK -> "topk_dense_rank_custom_order";
        };

        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".")
                .append(streamOperation);
        this.builder.append("_persistent");
        this.builder.append("::<");
        this.builder.append(comparator.to(DBSPComparatorExpression.class).getComparatorStructName());
        this.builder.append(", _, _");
        if (operator.numbering != DBSPIndexedTopKOperator.Numbering.ROW_NUMBER)
            this.builder.append(", _");
        this.builder.append(">(hash, ");
        operator.limit.accept(this.innerVisitor);
        if (operator.numbering != DBSPIndexedTopKOperator.Numbering.ROW_NUMBER) {
            this.builder.append(", ");
            DBSPExpression comp2 = operator.equalityComparator.comparator;
            DBSPExpression equalityComparison = this.generateEqualityComparison(comp2);
            equalityComparison.accept(this.innerVisitor);
        }
        this.builder.append(", ");
        operator.outputProducer.accept(this.innerVisitor);
        this.builder.append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPRankOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPExpression comparator = operator.getFunction();
        String streamOperation = switch (operator.numbering) {
            case ROW_NUMBER -> throw new UnimplementedException("ROW_NUMBER window function not yet implemented");
            case RANK -> "rank_custom_order";
            case DENSE_RANK -> "dense_rank_custom_order";
        };

        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".")
                .append(streamOperation);
        this.builder.append("_persistent");
        this.builder.append("::<");
        this.builder.append(comparator.to(DBSPComparatorExpression.class).getComparatorStructName());
        this.builder.append(", _, _, _, _, _>(").increase();
        this.builder.append("hash,").newline();

        operator.projectionFunc.accept(this.innerVisitor);
        this.builder.append(",").newline();

        // Comparator
        this.innerVisitor.generateComparator(operator.rankCmpFunc);
        this.builder.append(",").newline();

        operator.outputProducer.accept(this.innerVisitor);
        this.builder.decrease()
                .append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPRowNumberOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPExpression comparator = operator.getFunction();

        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".")
                .append(operator.operation);
        this.builder.append("_persistent");
        this.builder.append("::<");
        this.builder.append(comparator.to(DBSPComparatorExpression.class).getComparatorStructName());
        this.builder.append(", _, _>(").increase();
        this.builder.append("hash,").newline();

        operator.outputProducer.accept(this.innerVisitor);
        this.builder.decrease()
                .append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    String markDistinct(DBSPOperator operator, @SuppressWarnings("SameParameterValue") int outputNo) {
        if (!this.multisets.isMultiset(operator.getOutput(outputNo)))
            return ".mark_distinct()";
        return "";
    }

    String markDistinct(DBSPSimpleOperator operator) {
        return this.markDistinct(operator, 0);
    }

    @Override
    public VisitDecision preorder(DBSPAsofJoinOperator operator) {
        throw new UnimplementedException("Should have been lowered");
    }

    @Override
    public VisitDecision preorder(DBSPConcreteAsofJoinOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".")
                .append(operator.operation)
                .append("(&")
                .increase()
                .append(this.getInputName(operator, 1))
                .append(", ")
                .newline();
        operator.getFunction().accept(this.innerVisitor);
        this.builder.append(",").newline();
        operator.leftTimestamp.accept(this.innerVisitor);
        this.builder.append(",").newline();
        operator.rightTimestamp.accept(this.innerVisitor);
        this.builder.newline()
                .decrease()
                .append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    VisitDecision processJoinIndexOperator(DBSPJoinBaseOperator operator) {
        String operation = "join_index";
        if (operator.is(DBSPLeftJoinIndexOperator.class))
            operation = "left_join_index";
        if (operator.balanced)
            operation += "_balanced";
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".")
                .append(operation)
                .append("(&")
                .append(this.getInputName(operator, 1))
                .append(", ")
                .newline();
        // The function signature does not correspond to
        // the DBSP join_index operator; it must produce an iterator.
        DBSPClosureExpression closure = operator.getClosureFunction();
        closure = closure.body.some().closure(closure.parameters);
        closure.accept(this.innerVisitor);
        this.builder.append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.builder.newline();
        this.emitBalancerHints(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPJoinIndexOperator operator) {
        return this.processJoinIndexOperator(operator);
    }

    public VisitDecision preorder(DBSPStreamJoinIndexOperator operator) {
        if (this.options.languageOptions.incrementalize)
            throw new UnimplementedException("Not yet implemented");
        return this.processJoinIndexOperator(operator);
    }

    @Override
    public VisitDecision preorder(DBSPLagOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".")
                .append(operator.operation);
        this.builder.append("_persistent");
        this.builder.append("::<_, _, _, ");
        this.builder.append(operator.comparator.to(DBSPComparatorExpression.class).getComparatorStructName());
        this.builder.append(", _>")
                .append("(hash, ")
                .increase();
        DBSPISizeLiteral offset = new DBSPISizeLiteral(operator.offset);
        offset.accept(this.innerVisitor);
        this.builder.append(",").newline();
        operator.projection.accept(this.innerVisitor);
        this.builder.append(",").newline();
        operator.getFunction().accept(this.innerVisitor);
        this.builder.newline()
                .decrease()
                .append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.innerVisitor.setOperatorContext(null);
        this.tagStream(operator);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPLagWithWaterlineOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".")
                .append(operator.operation);
        this.builder.append("_persistent");
        this.builder.append("::<_, _, _, ");
        this.builder.append(operator.comparator.to(DBSPComparatorExpression.class).getComparatorStructName());
        this.builder.append(", _, _, _>")
                .append("(hash, &")
                .append(this.getInputName(operator, 1))
                .append(",")
                .increase();
        operator.aboveWaterline.accept(this.innerVisitor);
        this.builder.append(",").newline();
        DBSPISizeLiteral offset = new DBSPISizeLiteral(operator.offset);
        offset.accept(this.innerVisitor);
        this.builder.append(",").newline();
        operator.projection.accept(this.innerVisitor);
        this.builder.append(",").newline();
        operator.getFunction().accept(this.innerVisitor);
        this.builder.newline()
                .decrease()
                .append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.innerVisitor.setOperatorContext(null);
        this.tagStream(operator);
        return VisitDecision.STOP;
    }

    void emitWindowBounds(DBSPWindowBoundExpression lower, DBSPWindowBoundExpression upper) {
        this.builder.append("RelRange::new(").increase();
        lower.accept(this.innerVisitor);
        this.builder.append(",").newline();
        upper.accept(this.innerVisitor);
        this.builder.newline().decrease().append(")");
    }

    boolean inOuterCircuit() {
        return this.getParent().is(DBSPCircuit.class);
    }

    /** Depth of the circuit being generated: 0 for the root circuit, 1 inside a nested circuit */
    int nesting() {
        return this.inOuterCircuit() ? 0 : 1;
    }

    @Override
    public VisitDecision preorder(DBSPPartitionedRollingAggregateOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType outputStreamType = operator.outputStreamType(0, this.nesting());
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(" : ");
        outputStreamType.accept(this.innerVisitor);
        this.builder.newline().append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".");
        this.operationCall(operator);
        this.builder.increase();
        operator.partitioningFunction.accept(this.innerVisitor);
        this.builder.append(",").newline();
        operator.getFunction().accept(this.innerVisitor);
        this.builder.append(",").newline();
        this.emitWindowBounds(operator.lower, operator.upper);
        this.builder
                .decrease()
                .append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPPartitionedRollingAggregateWithWaterlineOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType outputStreamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(" : ");
        outputStreamType.accept(this.innerVisitor);
        this.builder.append(" = ")
                .append(this.getInputName(operator, 0))
                .append(".");
        this.operationCall(operator);
        this.builder.increase()
                .append("&")
                .append(this.getInputName(operator, 1))
                .append(", ");
        operator.partitioningFunction.accept(this.innerVisitor);
        this.builder.append(",").newline();
        operator.getFunction().accept(this.innerVisitor);
        this.builder.append(",").newline();
        this.emitWindowBounds(operator.lower, operator.upper);
        this.builder
                .decrease()
                .append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPAggregateOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ");
        this.builder.append(this.getInputName(operator, 0))
                    .append(".");
        this.operationCall(operator);
        this.builder.increase();
        operator.getFunction().accept(this.innerVisitor);
        this.builder.newline()
                .decrease()
                .append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPAggregateLinearPostprocessOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ");
        this.builder.append(this.getInputName(operator, 0))
                .append(".");
        this.operationCall(operator);
        this.builder.increase();
        operator.getFunction().accept(this.innerVisitor);
        this.builder.append(",").newline();
        operator.postProcess.accept(this.innerVisitor);
        this.builder.newline()
                .decrease()
                .append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPAggregateLinearPostprocessRetainKeysOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ");
        this.builder.append(this.getInputName(operator, 0))
                .append(".");
        this.operationCall(operator);
        this.builder.increase().append("&")
                .append(this.getInputName(operator, 1))
                // FIXME: temporary workaround until the compiler learns about TypedBox
                .append(".apply(|bound| TypedBox::<_, DynData>::new(bound.clone()))")
                .append(",").newline();
        operator.retainKeysFunction.accept(this.innerVisitor);
        this.builder.append(",").newline();
        operator.getFunction().accept(this.innerVisitor);
        this.builder.append(",").newline();
        operator.postProcess.accept(this.innerVisitor);
        this.builder.newline()
                .decrease()
                .append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPViewOperator operator) {
        this.computeHash(operator);
        this.builder.append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(" = ")
                .append(this.getInputName(operator, 0))
                .append(";")
                .newline();
        this.tagStream(operator);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPSumOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                    .append("let ")
                    .append(operator.getNodeName(this.preferHash))
                    .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ");
        if (!operator.inputs.isEmpty())
            this.builder.append(this.getInputName(operator, 0))
                        .append(".");
        this.builder.append(operator.operation)
                    .append("([");
        for (int i = 1; i < operator.inputs.size(); i++) {
            if (i > 1)
                this.builder.append(", ");
            this.builder.append("&").append(this.getInputName(operator, i));
        }
        this.builder.append("]");
        this.builder.append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPAtomicSumOperator operator) {
        throw new InternalCompilerError("Should have been lowered", operator);
    }

    @Override
    public VisitDecision preorder(DBSPSubtractOperator operator) {
        throw new InternalCompilerError("Should have been lowered", operator);
    }

    @Override
    public VisitDecision preorder(DBSPAccumulateConcatOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = circuit.")
                .append(operator.operation)
                .append("(&[(")
                .append(this.getInputName(operator, 0))
                .append(".shard(), true)])")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    IIndentStream writeComments(@Nullable String comment) {
        if (comment == null || comment.isEmpty())
            return this.builder;
        String[] parts = comment.split("\n");
        parts = Linq.map(parts, p -> "// " + p, String.class);
        return this.builder.intercalate("\n", parts);
    }

    IIndentStream writeComments(DBSPOperator operator) {
        if (this.options.ioOptions.verbosity < 1)
            return this.builder;
        boolean more = this.options.ioOptions.verbosity > 1;
        return this.writeComments(operator.getClass().getSimpleName() +
                " " + operator.getIdString() +
                (more ? (operator.comment != null ? "\n" + operator.comment : "") : ""));
    }

    /** Generate hints for the dynamic join balancer based on user-supplied annotations */
    void emitBalancerHints(DBSPBinaryOperator operator) {
        var strategies = operator.annotations.get(JoinStrategy.class);
        for (var strategy: strategies) {
            switch (strategy.strategy) {
                case Shard:
                case Balance:
                case Broadcast: {
                    this.postfix.recordHint(operator, strategy);
                    break;
                }
                default:
                    break;
            }
        }
    }

    VisitDecision processJoinBase(DBSPJoinBaseOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ");
        if (!operator.inputs.isEmpty())
            this.builder.append(this.getInputName(operator, 0))
                    .append(".");
        this.builder.append(operator.operation)
                .append("(&");
        this.builder.append(this.getInputName(operator, 1));
        this.builder.append(", ");
        operator.getFunction().accept(this.innerVisitor);
        this.builder.append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.builder.newline();
        this.emitBalancerHints(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPStreamJoinOperator operator) {
        return this.processJoinBase(operator);
    }

    @Override
    public VisitDecision preorder(DBSPJoinOperator operator) {
        return this.processJoinBase(operator);
    }

    @Override
    public VisitDecision preorder(DBSPStarJoinBaseOperator operator) {
        if (compiler.metadata.noStarJoins())
            throw new InternalCompilerError("Star join operator were not enabled");
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(null);
        DBSPType streamType = this.streamType(operator);
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ");
        this.builder.append(operator.operation);
        // A different function has to be called in nested circuits
        // DBSP operator name contains input count
        this.builder.append(operator.inputs.size());
        if (this.getParent().is(DBSPNestedOperator.class))
            this.builder.append("_nested");
        this.builder.append("(").increase();
        for (int index = 0; index < operator.inputs.size(); index++) {
            this.builder.append("&")
                    .append(this.getInputName(operator, index))
                    .append(",")
                    .newline();
        }
        DBSPClosureExpression closure = operator.getClosureFunction();
        if (operator.is(DBSPStarJoinIndexOperator.class))
            // The function signature does not correspond to
            // the DBSP star_join_index operator; it must produce an iterator.
            closure = closure.body.some().closure(closure.parameters);
        closure.accept(this.innerVisitor);
        this.builder.newline()
                .decrease()
                .append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPApplyNOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(null);
        DBSPType streamType = this.streamType(operator);
        this.builder.append("let streams = vec!(");
        for (int index = 0; index < operator.inputs.size(); index++) {
            this.builder.append("")
                    .append(this.getInputName(operator, index))
                    .append(".clone()")
                    .append(",");
        }
        this.builder.append(");").newline();
        this.writeComments(operator)
                .append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ");
        this.builder.append(operator.operation);
        this.builder.append("(circuit, streams.iter(),").newline();
        DBSPClosureExpression closure = operator.getClosureFunction();
        // In Rust this closure takes an iterator as the only argument
        this.builder.append("move |i| {").increase();
        for (DBSPParameter param: closure.parameters) {
            // Copy the iterator values into variables named like the parameters
            this.builder.append("let ")
                    .append(param.name)
                    .append("_ = i.next().unwrap();")
                    .newline();
            this.builder.append("let ")
                    .append(param.name)
                    .append(": ");
            param.type.accept(this.innerVisitor);
            this.builder.append(" = ")
                    .append(param.name)
                    .append("_.as_ref();")
                    .newline();
        }
        closure.body.accept(this.innerVisitor);
        this.builder.decrease().append("}");
        this.builder
                .append(")")
                .append(this.markDistinct(operator))
                .append(";");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPLeftJoinOperator operator) {
        return this.processJoinBase(operator);
    }

    @Override
    public VisitDecision preorder(DBSPLeftJoinIndexOperator operator) {
        return this.processJoinIndexOperator(operator);
    }

    /** Generates a source that the {@code generator} type produces from the value of {@code operator}. */
    VisitDecision constantSource(DBSPSimpleOperator operator, String generator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        Utilities.enforce(operator.function != null);
        this.builder.append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ")
                .append("circuit.add_source(")
                .increase()
                .append(generator)
                .append("::new(");
        operator.function.accept(this.innerVisitor);
        this.builder.append("));").decrease();
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPConstantOperator operator) {
        return this.constantSource(operator, "ConstantGenerator");
    }

    @Override
    public VisitDecision preorder(DBSPIncrementalConstantOperator operator) {
        return this.constantSource(operator, "IncrementalConstantGenerator");
    }

    /** Rejects an operator that only the Gen-2 engine runs. */
    VisitDecision noRustImplementation(DBSPOperator operator) {
        throw new InternalCompilerError("No Rust implementation for " + operator);
    }

    @Override
    public VisitDecision preorder(DBSPDelayOutputOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPDelayInputOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPIntegralOutputOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPIntegralInputOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPAccumulatorOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPAggregateKernelOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPChainAggregateKernelOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPConsolidateOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPDistinctKernelOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPJoinKernelOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPReorderOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPTopKKernelOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPAsofJoinKernelOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPLinearAggregateKernelOperator operator) {
        return this.noRustImplementation(operator);
    }

    @Override
    public VisitDecision preorder(DBSPNowOperator operator) {
        this.computeHash(operator);
        this.innerVisitor.setOperatorContext(operator);
        DBSPType streamType = this.streamType(operator);
        Utilities.enforce(operator.function != null);
        this.builder.append("let ")
                .append(operator.getNodeName(this.preferHash))
                .append(": ");
        streamType.accept(this.innerVisitor);
        this.builder.append(" = ")
                .append("circuit.add_source(")
                .increase()
                .append("Generator::new(|| ");
        this.builder.append("if Runtime::worker_index() == 0 {");
        operator.function.accept(this.innerVisitor);
        this.builder.append("} else {");
        if (operator.outputType.is(DBSPTypeZSet.class)) {
            DBSPZSetExpression empty = DBSPZSetExpression.emptyWithElementType(
                    operator.getOutputZSetElementType());
            empty.accept(this.innerVisitor);
        } else {
            Utilities.enforce(operator.function.to(DBSPIndexedZSetExpression.class).isEmpty());
            operator.function.accept(this.innerVisitor);
        }
        this.builder.append("})")
                .newline()
                .decrease()
                .append(");");
        this.tagStream(operator);
        this.innerVisitor.setOperatorContext(null);
        return VisitDecision.STOP;
    }

    // Keeps track of tables that have to be materialized at a different point in the circuit.
    final Bijection<DBSPSourceMultisetOperator, DBSPControlledKeyFilterOperator> materialization = new Bijection<>();

    /** Discover input nodes that immediately feed the left input of a controlled_key_filter operator. */
    void discoverLateMaterializations(DBSPCircuit circuit) {
        // This pattern is generated by inputs with LATENESS annotations.
        // If the input table is materialized, the materialized stream has
        // to be the output of the controlled_key_filter operator.
        for (DBSPOperator op: circuit.getAllOperators()) {
            // I don't think we need to recurse for nested nodes; the input nodes are all the outer level
            if (op.is(DBSPControlledKeyFilterOperator.class)) {
                DBSPControlledKeyFilterOperator filter = op.to(DBSPControlledKeyFilterOperator.class);
                DBSPOperator left = filter.left().operator;
                if (!left.is(DBSPSourceMultisetOperator.class)) continue;
                DBSPSourceMultisetOperator source = left.to(DBSPSourceMultisetOperator.class);
                if (source.metadata.materialized)
                    this.materialization.map(source, filter);
            }
        }
    }

    /** A view and all its indexes */
    public static class ViewAndIndexes {
        @Nullable DBSPSinkOperator view;
        final List<DBSPSinkOperator> indexes = new ArrayList<>();

        ViewAndIndexes() {
            this.view = null;
        }

        void setView(DBSPSinkOperator view) {
            Utilities.enforce(!view.isIndex());
            Utilities.enforce(this.view == null);
            this.view = view;
        }

        void addIndex(DBSPSinkOperator index) {
            Utilities.enforce(index.isIndex());
            this.indexes.add(index);
        }

        @Nullable
        public DBSPSinkOperator firstIndex() {
            if (this.indexes.isEmpty())
                return null;
            return this.indexes.get(0);
        }

        public boolean isEmpty() {
            return this.indexes.isEmpty();
        }

        public DBSPSinkOperator getView() {
            return Objects.requireNonNull(this.view);
        }
    }

    /** Key is a view name, value is the view and its indexes */
    Map<String, ViewAndIndexes> indexes = new HashMap<>();

    /** Group the indexes of each view of the circuit by view name. */
    public static Map<String, ViewAndIndexes> discoverIndexes(DBSPCircuit circuit) {
        Map<String, ViewAndIndexes> result = new HashMap<>();
        for (DBSPOperator op: circuit.getAllOperators()) {
            if (op.is(DBSPSinkOperator.class)) {
                DBSPSinkOperator sink = op.to(DBSPSinkOperator.class);
                if (sink.isIndex()) {
                    ViewAndIndexes viewAndIndexes = result.computeIfAbsent(sink.query, k -> new ViewAndIndexes());
                    viewAndIndexes.addIndex(sink);
                } else {
                    ViewAndIndexes viewAndIndexes = result.computeIfAbsent(sink.viewName.name(), k -> new ViewAndIndexes());
                    viewAndIndexes.setView(sink);
                }
            }
        }
        return result;
    }

    /** Use the indexes that {@link #discoverIndexes} found, for a visitor that does not visit the whole circuit. */
    public ToRustVisitor withIndexes(Map<String, ViewAndIndexes> indexes) {
        this.indexes = indexes;
        return this;
    }

    @Override
    public Token startVisit(IDBSPOuterNode node) {
        Token result = super.startVisit(node);
        DBSPCircuit circuit = node.to(DBSPCircuit.class);
        this.discoverLateMaterializations(circuit);
        this.indexes = discoverIndexes(circuit);
        return result;
    }
}
