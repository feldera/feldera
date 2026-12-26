package org.dbsp.sqlCompiler.compiler.backend.rust.multi;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.DBSPDeclaration;
import org.dbsp.sqlCompiler.circuit.ICircuit;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNestedOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSourceBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPViewBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPViewDeclarationOperator;
import org.dbsp.sqlCompiler.circuit.operator.IInputOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.InputColumnMetadata;
import org.dbsp.sqlCompiler.compiler.backend.rust.BaseRustCodeGenerator;
import org.dbsp.sqlCompiler.compiler.backend.rust.RustFileWriter;
import org.dbsp.sqlCompiler.compiler.backend.rust.RustWriter;
import org.dbsp.sqlCompiler.compiler.backend.rust.ToRustVisitor;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitPostfix;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.IDBSPNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPPathExpression;
import org.dbsp.sqlCompiler.ir.statement.DBSPFunctionItem;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.dbsp.sqlCompiler.ir.type.user.DBSPComparatorType;
import org.dbsp.util.Utilities;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.MultisetAnalysis;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Data structure representing the crates generated for a program
 * when compiled using multiple crates. */
public class MultiCrates {
    final File rootDirectory;
    final CrateGenerator main;
    final CrateGenerator globals;
    final DBSPCompiler compiler;
    final List<CrateGenerator> generators;
    final Map<Integer, CrateGenerator> tupleCrates;
    final Map<Integer, CrateGenerator> semiCrates;
    @Nullable
    Map<String, DBSPDeclaration> declarationMap = null;
    final CircuitPostfix materializations;

    final RustWriter.StructuresUsed used;
    final String pipelineName;
    public final static String FILE_PREFIX = "feldera_pipe_";
    public final static String CRATES_DIRECTORY = "crates";

    public String getGlobalsName() {
        return FILE_PREFIX + this.pipelineName + "_globals";
    }

    public String getMainName() {
        return FILE_PREFIX + this.pipelineName + "_main";
    }

    public boolean enterprise() {
        return this.compiler.options.ioOptions.enterprise;
    }

    MultiCrates(File rootDirectory, String pipelineName, DBSPCompiler compiler, RustWriter.StructuresUsed used,
                CircuitPostfix materializations) {
        this.pipelineName = pipelineName;
        this.compiler = compiler;
        this.used = used;
        this.generators = new ArrayList<>();
        this.tupleCrates = new HashMap<>();
        this.semiCrates = new HashMap<>();
        this.rootDirectory = rootDirectory;
        this.materializations = materializations;
        boolean enterprise = this.enterprise();

        CircuitWriter mainWriter = new CircuitWriter(this.materializations);
        BaseRustCodeGenerator globalsWriter = new RustFileWriter(this.materializations)
                .withUdf(true).withMalloc(false).withGenerateTuples(false);
        // Main crate contains the circuit
        this.main = new CrateGenerator(this.rootDirectory, CRATES_DIRECTORY, this.getMainName(), mainWriter,
                enterprise, !compiler.options.generateMultiCrateMain(), compiler.options.ioOptions.testing);

        // One crate for each tuple size used
        for (int i : used.tupleSizesUsed) {
            if (used.isPredefined(i)) continue;
            RustWriter.StructuresUsed t = new RustWriter.StructuresUsed();
            t.tupleSizesUsed.add(i);
            BaseRustCodeGenerator tWriter = new RustFileWriter(this.materializations)
                    .setUsed(t).withUdf(false).withMalloc(false);
            CrateGenerator tuple = new CrateGenerator(
                    this.rootDirectory, CRATES_DIRECTORY, FILE_PREFIX + "tuple" + i, tWriter,
                    enterprise, true, compiler.options.ioOptions.testing);
            Utilities.putNew(this.tupleCrates, i, tuple);
            this.main.addDependency(tuple);
        }

        // One crate for each semigroup size used
        for (int i : used.semigroupSizesUsed) {
            RustWriter.StructuresUsed t = new RustWriter.StructuresUsed();
            t.semigroupSizesUsed.add(i);
            BaseRustCodeGenerator tWriter = new RustFileWriter(this.materializations)
                    .setUsed(t).withUdf(false).withMalloc(false);
            CrateGenerator semi = new CrateGenerator(
                    this.rootDirectory, CRATES_DIRECTORY, FILE_PREFIX + "semi" + i, tWriter,
                    enterprise, true, compiler.options.ioOptions.testing);
            if (!used.isPredefined(i)) {
                CrateGenerator tuple = Utilities.getExists(this.tupleCrates, i);
                semi.addDependency(tuple);
            }
            Utilities.putNew(this.semiCrates, i, semi);
        }

        // Crate with global variables
        this.globals = new CrateGenerator(this.rootDirectory, CRATES_DIRECTORY, this.getGlobalsName(),
                globalsWriter, enterprise, true, compiler.options.ioOptions.testing);
        this.main.addDependency(this.globals);
    }

    /** @param multisets The multiset analysis applied to {@code circuit}
     *  @param indexes   The indexes of each view of {@code circuit}, by view name */
    CrateGenerator createOperatorCrate(DBSPCircuit circuit, DBSPOperator operator, ICircuit parent,
                                       boolean enterprise, MultisetAnalysis multisets,
                                       Map<String, ToRustVisitor.ViewAndIndexes> indexes) {
        String name = FILE_PREFIX + operator.getNodeName(true);
        SingleOperatorWriter single = new SingleOperatorWriter(
                operator, circuit, parent, this.materializations, multisets, indexes);
        return new CrateGenerator(this.rootDirectory, CRATES_DIRECTORY, name, single,
                enterprise, true, compiler.options.ioOptions.testing);
    }

    static class UsesComparator extends InnerVisitor {
        public boolean found = false;

        public UsesComparator(DBSPCompiler compiler) {
            super(compiler);
        }

        public VisitDecision preorder(DBSPComparatorType type) {
            this.found = true;
            return VisitDecision.STOP;
        }
    }

    static class UsesGlobals extends InnerVisitor {
        public boolean found = false;
        final Map<String, DBSPDeclaration> declarations;

        public UsesGlobals(DBSPCompiler compiler, Map<String, DBSPDeclaration> declarations) {
            super(compiler);
            this.declarations = declarations;
        }

        @Override
        public VisitDecision preorder(DBSPType type) {
            return VisitDecision.STOP;
        }

        public VisitDecision preorder(DBSPPathExpression expression) {
            String string = expression.path.asString();
            if (this.declarations.containsKey(string)) {
                DBSPDeclaration decl = this.declarations.get(string);
                if (expression.getType().code == DBSPTypeCode.ANY ||
                        decl.item.is(DBSPFunctionItem.class) ||
                        decl.item.getType().sameType(expression.getType()))
                    this.found = true;
            }
            return VisitDecision.STOP;
        }
    }

    /** Apply 'visitor' to all the expressions in the crate of 'operator'.
     * The crate of a table also computes the default values of the columns. */
    static void visitExpressions(InnerVisitor visitor, DBSPOperator operator) {
        operator.accept(visitor.getCircuitVisitor(false));
        IInputOperator input = operator.as(IInputOperator.class);
        if (input == null)
            return;
        for (InputColumnMetadata column : input.getMetadata().getColumns()) {
            if (column.defaultValue != null)
                visitor.apply(column.defaultValue);
        }
    }

    boolean usesGlobals(DBSPOperator operator) {
        Utilities.enforce(this.declarationMap != null);
        UsesGlobals finder = new UsesGlobals(this.compiler, this.declarationMap);
        visitExpressions(finder, operator);
        if (finder.found)
            return true;

        UsesComparator uc = new UsesComparator(this.compiler);
        for (var input : operator.inputs) {
            uc.apply(input.outputType());
        }
        return uc.found;
    }

    CrateGenerator tupleCrate(int tupleSize) {
        return Utilities.getExists(this.tupleCrates, tupleSize);
    }

    void addDependencies(CrateGenerator op, DBSPOperator operator) {
        this.main.addDependency(op);
        if (this.usesGlobals(operator))
            op.addDependency(this.globals);
        RustWriter.StructuresUsed locallyUsed = new RustWriter.StructuresUsed();
        RustWriter.FindInnerResources finder = new RustWriter.FindInnerResources(compiler, locallyUsed);
        if (!operator.is(DBSPNestedOperator.class)) {
            finder.setOperatorContext(operator);
            visitExpressions(finder, operator);
        }

        for (var input : operator.inputs) {
            input.outputType().accept(finder);
        }
        for (int i = 0; i < operator.outputCount(); i++) {
            var out = operator.getOutput(i);
            if (out.exists())
                out.outputType().accept(finder);
        }
        for (int i : locallyUsed.tupleSizesUsed) {
            if (locallyUsed.isPredefined(i)) continue;
            CrateGenerator gen = this.tupleCrate(i);
            op.addDependency(gen);
        }
        for (int i : locallyUsed.semigroupSizesUsed) {
            CrateGenerator gen = Utilities.getExists(this.semiCrates, i);
            op.addDependency(gen);
        }
    }

    void addNodes(List<IDBSPNode> nodes) {
        RustWriter.StructuresUsed locallyUsed = new RustWriter.StructuresUsed();
        RustWriter.FindInnerResources finder = new RustWriter.FindInnerResources(compiler, locallyUsed);

        Set<String> globalDeclarations = new HashSet<>();
        for (IDBSPNode node: nodes) {
            if (node.is(IDBSPInnerNode.class))
                this.globals.add(node);
            else {
                DBSPCircuit circuit = node.to(DBSPCircuit.class);
                this.main.add(circuit);
                for (DBSPDeclaration decl: circuit.declarations) {
                    // The same declaration may be repeated in multiple circuits
                    if (!globalDeclarations.contains(decl.item.getName())) {
                        this.globals.add(decl.item);
                        globalDeclarations.add(decl.item.getName());
                    }
                }
                this.declarationMap = circuit.declarationMap;
                MultisetAnalysis multisets = new MultisetAnalysis(this.compiler);
                multisets.apply(circuit);
                Map<String, ToRustVisitor.ViewAndIndexes> indexes = ToRustVisitor.discoverIndexes(circuit);
                for (DBSPOperator operator: circuit.allOperators) {
                    CrateGenerator op;
                    if (operator.is(DBSPNestedOperator.class)) {
                        DBSPNestedOperator nested = operator.to(DBSPNestedOperator.class);
                        NestedOperatorWriter writer = new NestedOperatorWriter(nested, circuit, this.materializations, multisets);
                        String name = FILE_PREFIX + operator.getNodeName(true);
                        op = new CrateGenerator(this.rootDirectory, CRATES_DIRECTORY, name, writer,
                                this.enterprise(), true, compiler.options.ioOptions.testing);
                        op.add(nested);
                        for (DBSPOperator inside: nested.getAllOperators()) {
                            if (inside.is(DBSPViewDeclarationOperator.class))
                                continue;
                            CrateGenerator insideOp = this.createOperatorCrate(
                                    circuit, inside.to(DBSPSimpleOperator.class), nested, this.enterprise(),
                                    multisets, indexes);
                            this.addDependencies(insideOp, inside);
                            op.addDependency(insideOp);
                            this.generators.add(insideOp);
                        }
                    } else {
                        op = this.createOperatorCrate(circuit, operator, circuit, this.enterprise(), multisets, indexes);
                    }

                    if (this.compiler.options.ioOptions.emitHandles &&
                            (operator.is(DBSPSourceBaseOperator.class) || operator.is(DBSPViewBaseOperator.class))) {
                        finder.apply(operator.outputType(0));
                    }

                    this.addDependencies(op, operator);
                    this.generators.add(op);
                }
            }

            for (int i : locallyUsed.tupleSizesUsed) {
                if (locallyUsed.isPredefined(i)) continue;
                CrateGenerator gen = this.tupleCrate(i);
                this.main.addDependency(gen);
            }
        }

        // Check to see whether the globals crate needs any tuples
        // and add them as dependencies.
        RustWriter.StructuresUsed used = this.globals.codeGenerator.to(RustFileWriter.class).analyze(this.compiler);
        for (var tupleSize: used.tupleSizesUsed) {
            if (used.isPredefined(tupleSize)) continue;
            CrateGenerator gen = this.tupleCrate(tupleSize);
            this.globals.addDependency(gen);
        }
    }

    void write() throws IOException {
        File file = new File(new File(
                new File(new File(globals.baseDirectory, MultiCrates.CRATES_DIRECTORY), globals.crateName), "src"),
                DBSPCompiler.UDF_FILE_NAME);
        if (!file.exists()) {
            Utilities.createEmptyFile(file.toPath());
        }

        for (CrateGenerator gen: this.semiCrates.values())
            gen.write(this.compiler);
        for (CrateGenerator gen: this.tupleCrates.values())
            gen.write(this.compiler);
        Map<CrateGenerator, CrateGenerator> written = new HashMap<>();
        for (CrateGenerator op: this.generators) {
            if (written.containsKey(op)) {
                String current = op.dump(this.compiler);
                CrateGenerator prev = written.get(op);
                String previous = prev.dump(this.compiler);
                if (!current.equals(previous)) {
                    throw new InternalCompilerError("Hash collision for different crates\n" + current + "\n" + previous);
                }
            }
            written.put(op, op);
            op.write(this.compiler);
        }

        // Emit after processing the operators.
        // This gives them a chance to accumulate information in LateMaterializations.
        this.globals.write(this.compiler);
        this.main.write(compiler);
    }
}
