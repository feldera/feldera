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

package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity.MergeGC;
import org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity.InsertLimiters;
import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.compiler.AnalyzedSet;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.ProgramMetadata;
import org.dbsp.sqlCompiler.compiler.backend.RustCircuitPass;
import org.dbsp.sqlCompiler.compiler.errors.CompilationError;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.visitors.inner.CanonicalForm;
import org.dbsp.sqlCompiler.compiler.visitors.inner.CreateRuntimeErrorWrappers;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ImplementStatics;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Simplify;
import org.dbsp.sqlCompiler.compiler.visitors.inner.SimplifyConditionals;
import org.dbsp.sqlCompiler.compiler.visitors.inner.SimplifyWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expandCasts.ExpandCasts;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expandCasts.ExpandMetadataCasts;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expandCasts.ExpandSafeCasts;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expandCasts.ExpandUnsafeCasts;
import org.dbsp.sqlCompiler.compiler.visitors.outer.indexSharing.DuplicateSharedIndexes;
import org.dbsp.sqlCompiler.compiler.visitors.outer.indexSharing.FindMapChains;
import org.dbsp.sqlCompiler.compiler.visitors.outer.indexSharing.FindSharedIndexes;
import org.dbsp.sqlCompiler.compiler.visitors.outer.indexSharing.CollapseSharedChains;
import org.dbsp.sqlCompiler.compiler.visitors.outer.indexSharing.ReplaceSharedIndexes;
import org.dbsp.sqlCompiler.compiler.visitors.outer.indexSharing.ShareIndexes;
import org.dbsp.sqlCompiler.compiler.visitors.outer.indexSharing.ShareOutputIntegrators;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.LeftJoinChains;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.MultisetAnalysis;
import org.dbsp.sqlCompiler.compiler.visitors.outer.merkle.CheckPersistentIds;
import org.dbsp.sqlCompiler.compiler.visitors.outer.merkle.HashPrefixPass;
import org.dbsp.sqlCompiler.compiler.visitors.outer.merkle.MerkleHashes;
import org.dbsp.sqlCompiler.compiler.visitors.outer.merkle.SetOperatorHashes;
import org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity.MonotoneAnalyzer;
import org.dbsp.sqlCompiler.compiler.visitors.outer.temporal.ReorderTemporalFilters;
import org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity.CheckRetain;
import org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity.OrderErrorConsumers;
import org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity.SeparateIntegrators;
import org.dbsp.sqlCompiler.compiler.visitors.outer.recursive.BuildNestedOperators;
import org.dbsp.sqlCompiler.compiler.visitors.outer.recursive.FixupViewReferences;
import org.dbsp.sqlCompiler.compiler.visitors.outer.recursive.RecursiveComponents;
import org.dbsp.sqlCompiler.compiler.visitors.outer.recursive.SubstituteLeftJoins;
import org.dbsp.sqlCompiler.compiler.visitors.outer.recursive.ValidateRecursiveOperators;
import org.dbsp.sqlCompiler.compiler.visitors.outer.temporal.ImplementNow;
import org.dbsp.sqlCompiler.compiler.visitors.outer.temporal.CircuitContainsNow;
import org.dbsp.sqlCompiler.compiler.visitors.outer.temporal.BreakFilters;
import org.dbsp.sqlCompiler.compiler.visitors.outer.temporal.DesugarNowEquality;
import org.dbsp.sqlCompiler.compiler.visitors.outer.temporal.MergeFilters;
import org.dbsp.sqlCompiler.compiler.visitors.outer.windowSharing.ShareWindowIntegrals;
import org.dbsp.sqlCompiler.compiler.visitors.outer.windowSharing.FindWindowGroups;
import org.dbsp.sqlCompiler.compiler.visitors.outer.windowSharing.ImplementWindowGroups;
import org.dbsp.sqlCompiler.compiler.visitors.unusedFields.UnusedFields;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.DeferCarriedColumns;
import org.dbsp.sqlCompiler.compiler.visitors.unusedFields.TrimFilters;
import org.dbsp.sqlCompiler.compiler.visitors.unusedFields.TrimWindows;
import org.dbsp.sqlCompiler.ir.IDBSPOuterNode;
import org.dbsp.util.Utilities;

import org.dbsp.sqlCompiler.compiler.backend.ToJsonOuterVisitor.OptimizerSnapshots;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/** All optimizations applied to circuits. */
public class CircuitOptimizer extends Passes {
    /** Names of the passes that {@link ProgramMetadata#DISABLE_OPTIMIZATIONS} lists. */
    final Set<String> disabled;
    /** Names of all the passes, sorted. */
    final Set<String> passNames;
    private final OptimizerSnapshots snapshots;

    public CircuitOptimizer(DBSPCompiler compiler) {
        super("Optimizer", compiler);
        this.disabled = new HashSet<>(compiler.metadata.disabledOptimizations());
        this.passNames = new TreeSet<>();
        this.snapshots = new OptimizerSnapshots(compiler);
        this.createOptimizer();
        this.checkDisabled();
    }

    /** Add {@code pass} unless {@link ProgramMetadata#DISABLE_OPTIMIZATIONS} lists its name. */
    @Override
    public void add(CircuitTransform pass) {
        String name = pass.getName();
        this.passNames.add(name);
        if (this.disabled.contains(name))
            return;
        super.add(this.selectImplementation(pass));
    }

    private CircuitTransform selectImplementation(CircuitTransform pass) {
        if (!this.compiler.options.ioOptions.rustOptimizerPasses)
            return pass;
        if (pass instanceof Conditional conditional) {
            if (conditional.transform instanceof Lineage || conditional.transform instanceof Gen2Passes || conditional.transform instanceof InsertWeightValidation
                    || conditional.transform instanceof RemoveStarJoins)
                return conditional.withTransform(new RustCircuitPass(this.compiler, conditional.transform, this.snapshots));
            return pass;
        }
        if (pass instanceof LeftJoinChains || pass instanceof FuseExpensiveMaps || pass instanceof MergeGC || pass instanceof FindUnboundedState || pass instanceof ShareIndexes || pass instanceof ExpandIndexedInputs || pass instanceof ExpandAggregates || pass instanceof MerkleHashes
                || pass instanceof RemoveUselessLeftJoins || pass instanceof ShareWindowIntegrals) {
            ((Passes) pass).passes.replaceAll(this::selectImplementation);
            return pass;
        }
        boolean supported;
        if (pass instanceof OptimizeWithGraph graph) {
            supported = switch (pass.getName()) {
                case "PushDifferentialsUp", "BalancedJoins", "ChainVisitor", "StrayGC" -> true;
                default -> false;
            };
            if (!supported && graph.transform instanceof Passes iteration)
                iteration.passes.replaceAll(this::selectImplementation);
        } else {
            supported = pass instanceof LowerCircuitVisitor
                    || pass instanceof CloneOperatorsWithFanout
                    || pass instanceof Graph || pass instanceof CreateStarJoins.FindJoinTrees
                    || pass instanceof FuseExpensiveMaps.Fuse || pass instanceof CreateStarJoins.ReplaceStarJoins
                    || pass instanceof LowerAsof.LowerAsofInner || pass instanceof LowerAsof.MoveGC || pass instanceof LowerAsof.OrderGcDependencies
                    || pass instanceof MergeGC.MergeNoops || pass instanceof MergeGC.MergeRetain
                    || pass instanceof HashPrefixPass || pass instanceof SetOperatorHashes || pass instanceof CheckPersistentIds
                    || pass instanceof MergeGC.FindEquivalentNoops
                    || pass instanceof MergeGC.FindMultipleRetains || pass instanceof CollapseSharedChains || pass instanceof ReplaceSharedIndexes || pass instanceof RemoveUselessLeftJoinsVisitor
                    || pass instanceof FindWindowGroups || pass instanceof ImplementWindowGroups
                    || pass instanceof FindMapChains || pass instanceof FindSharedIndexes || pass instanceof DuplicateSharedIndexes
                    || pass instanceof org.dbsp.sqlCompiler.compiler.visitors.unusedFields.ReplaceCommonProjections
                    || pass instanceof org.dbsp.sqlCompiler.compiler.visitors.unusedFields.FindCommonProjections
                    || pass instanceof DeferCarriedColumns || pass instanceof TrimFilters || pass instanceof TrimWindows || pass instanceof UnusedFields.FindUnusedInputFields || pass instanceof UnusedFields.TrimInputs
                    || pass instanceof ExpandIndexedInputs.IndexedInputs || pass instanceof ExpandAggregates.ExpandStreamAggregates
                    || pass instanceof OptimizeProjectionVisitor || pass instanceof PullFilterVisitor
                    || pass instanceof ShareOutputIntegrators || pass instanceof FilterJoinVisitor || pass instanceof AppendOnly
                    || pass instanceof DecomposeExpensiveFilters || pass instanceof CircuitContainsNow || pass instanceof BreakFilters
                    || pass instanceof ReorderTemporalFilters.Scan || pass instanceof ReorderTemporalFilters.Reorder
                    || pass instanceof MergeFilters || pass instanceof DesugarNowEquality
                    || pass instanceof FuseIntoArrayAgg || pass instanceof ComparatorDeclarations
                    || pass instanceof CompactNames || pass instanceof TagRegions
                    || pass instanceof RemoveDeindexOperators || pass instanceof RemoveNoops || pass instanceof DeadCode
                    || pass instanceof OptimizeIncrementalVisitor || pass instanceof IncrementalizeVisitor
                    || pass instanceof NoIntegralVisitor || pass instanceof ValidateRecursiveOperators
                    || pass instanceof CSE || pass instanceof MergeSums || pass instanceof RemoveIAfterD
                    || pass instanceof ImplementChains || pass instanceof ImplementJoins || pass instanceof RemoveTable
                    || pass instanceof ExpandAggregateZero || pass instanceof DeterministicFunctions
                    || pass instanceof ConstantViews || pass instanceof CircuitStatistics || pass instanceof ExpandMetadataCasts
                    || pass instanceof LinearPostprocessRetainKeys || pass instanceof ExpandHop
                    || pass instanceof InsertLimiters || pass instanceof CheckRetain || pass instanceof SeparateIntegrators || pass instanceof OrderErrorConsumers
                    || pass instanceof RemoveIdentityOperators || pass instanceof FixupViewReferences || pass instanceof BuildNestedOperators
                    || pass instanceof SubstituteLeftJoins || pass instanceof EnsureDistinctOutputs || pass instanceof MultisetAnalysis
                    || pass instanceof FindUnboundedState.DetectStreamingOperations || pass instanceof FindUnboundedState.FindGCedStreams
                    || pass instanceof FindUnboundedState.FindBounded || pass instanceof FindUnboundedState.CollectUnbounded
                    || pass instanceof OptimizeDistinctVisitor
                    || (pass instanceof CircuitDispatcher dispatcher && dispatcher.innerVisitor instanceof NoConnectorMetadata)
                    || (pass instanceof CircuitRewriter rewriter && (rewriter.transform instanceof AdjustSqlIndex
                        || rewriter.getName().equals("EnsureExpressionTrees") || rewriter.transform instanceof SimplifyWaterline
                        || rewriter.transform instanceof CanonicalForm || rewriter.transform instanceof SimplifyConditionals
                        || rewriter.transform.getClass() == Simplify.class
                        || rewriter.transform instanceof ExpandSafeCasts || rewriter.transform instanceof ExpandUnsafeCasts
                        || rewriter.transform instanceof CreateRuntimeErrorWrappers || rewriter.transform instanceof UDFInliner))
                    || pass instanceof RemoveViewOperators || pass instanceof CheckHints
                    || pass instanceof PropagateConstants || pass instanceof PropagateEmptySources || pass instanceof RemoveConstantFilters;
        }
        return supported ? new RustCircuitPass(this.compiler, pass, this.snapshots) : pass;
    }

    /** Warn about each name in {@link ProgramMetadata#DISABLE_OPTIMIZATIONS} that is not
     * the name of a pass. */
    void checkDisabled() {
        for (String name : this.compiler.metadata.disabledOptimizations()) {
            if (this.passNames.contains(name))
                continue;
            this.compiler.reportWarning(
                    this.compiler.metadata.getPosition(ProgramMetadata.DISABLE_OPTIMIZATIONS),
                    "Unknown optimization", Utilities.singleQuote(name) +
                            " is not the name of a compiler pass; the passes are: " +
                            String.join(", ", this.passNames));
        }
    }

    /** Add a pass created ny {@code create} preceded by {@link MultisetAnalysis}. */
    void addWithMultisets(Function<MultisetAnalysis, CircuitTransform> create) {
        MultisetAnalysis multisets = new MultisetAnalysis(this.compiler);
        CircuitTransform pass = create.apply(multisets);
        this.add(new Passes(pass.getName(), this.compiler, this.selectImplementation(multisets), this.selectImplementation(pass)));
    }

    static class StopOnError extends CircuitVisitor {
        public StopOnError(DBSPCompiler compiler) {
            super(compiler);
        }

        @Override
        public Token startVisit(IDBSPOuterNode node) {
            if (this.compiler().hasErrors())
                throw new CompilationError("Stopping compilation");
            return super.startVisit(node);
        }
    }

    void createOptimizer() {
        CompilerOptions options = this.compiler.options;
        // Example dumping circuit to a png file
        // this.dump(3);
        // First part of optimizations may still synthesize some circuit components
        this.add(new UDFInliner(compiler).getCircuitRewriter(false));
        // Runs before ImplementNow so temporal filters compare fields instead of
        // expensive computations, which makes them implementable as windows
        this.add(new DecomposeExpensiveFilters(compiler));
        this.add(new ImplementNow(compiler, this::selectImplementation));
        this.add(new Conditional(compiler, new Lineage(compiler, true), () -> compiler.options.ioOptions.correlatedColumns));
        this.add(new DeterministicFunctions(compiler));
        this.add(new NoConnectorMetadata(compiler).getCircuitVisitor(true));
        this.add(new StopOnError(compiler));
        this.add(new RecursiveComponents(compiler, this::selectImplementation));
        this.add(new DeadCode(compiler, options.languageOptions.generateInputForEveryTable));
        if (options.languageOptions.outputsAreSets)
            this.addWithMultisets(multisets -> new EnsureDistinctOutputs(compiler, multisets));
        this.addWithMultisets(multisets -> new PropagateConstants(compiler, multisets));
        this.add(new PropagateEmptySources(compiler));
        this.add(new MergeSums(compiler));
        this.add(new Conditional(compiler, new CreateStarJoins(compiler, this::selectImplementation), () -> !this.compiler.metadata.noStarJoins()));
        this.add(new OptimizeWithGraph(compiler, g -> new RemoveNoops(compiler, g)));
        AnalyzedSet<DBSPOperator> operatorsAnalyzed = new AnalyzedSet<>();
        this.add(new OptimizeWithGraph(compiler,
                g -> new OptimizeProjections(compiler, true, g, operatorsAnalyzed), 1));
        this.add(new FuseExpensiveMaps(compiler));
        this.add(new RemoveViewOperators(compiler, false));
        this.add(new LeftJoinChains(compiler));
        this.add(new UnusedFields(compiler, this::selectImplementation));
        this.add(new RemoveUselessLeftJoins(compiler));
        this.add(new CSE(compiler));
        // First invocation, fuses aggregates and maps
        this.add(new FuseIntoArrayAgg(compiler));
        this.add(new ExpandAggregates(compiler, compiler.weightVar));
        this.add(new ExpandAggregateZero(compiler));
        this.add(new Conditional(compiler, new RemoveStarJoins(compiler), this.compiler.metadata::noStarJoins));
        this.add(new DeadCode(compiler, true));
        this.add(new PropagateEmptySources(compiler));
        this.addWithMultisets(multisets -> new OptimizeDistinctVisitor(compiler, multisets));
        // This is useful even without incrementalization if we have recursion
        this.add(new OptimizeIncrementalVisitor(compiler));
        this.add(new DeadCode(compiler, true));
        if (options.languageOptions.incrementalize) {
            this.add(new IncrementalizeVisitor(compiler));
        }
        this.add(new OptimizeIncrementalVisitor(compiler));
        this.add(new RemoveIAfterD(compiler));
        this.add(new DeadCode(compiler, true));
        this.add(new Simplify(compiler).circuitRewriter(true));
        this.add(new RemoveConstantFilters(compiler));
        // RemoveConstantFilters has just turned constant-false filters into empty constants
        this.add(new PropagateEmptySources(compiler));
        this.add(new OptimizeWithGraph(compiler, g -> new OptimizeProjectionVisitor(compiler, g)));
        this.add(new OptimizeWithGraph(compiler, g -> new PullFilterVisitor(compiler, g)));
        this.add(new OptimizeWithGraph(compiler,
                g -> new OptimizeProjections(compiler, true, g, operatorsAnalyzed)));
        this.add(new ShareIndexes(compiler));
        // Windows share an input only if the operators computing it are shared.  For the filters
        // that ImplementNow generates this happens once the projections above them have been
        // fused, which is after the CSE earlier in this pipeline.
        this.add(new CSE(compiler));
        this.add(new ShareWindowIntegrals(compiler));
        // Combining Joins with subsequent filters can improve the precision of the monotonicity analysis
        this.add(new OptimizeWithGraph(compiler, g -> new FilterJoinVisitor(compiler, g)));
        // Runs before MonotoneAnalyzer, whose SeparateIntegrators gives the join its own integral
        // wherever garbage collection needs it
        this.add(new ShareOutputIntegrators(compiler));
        this.add(new MonotoneAnalyzer(compiler, this::selectImplementation));
        // Can remove this table after the monotone analysis only
        this.add(new RemoveTable(compiler, DBSPCompiler.ERROR_TABLE_NAME));
        // The circuit is complete here, start optimizing for real.

        this.add(new OptimizeWithGraph(compiler, g -> new CloneOperatorsWithFanout(compiler, g)));
        this.add(new LinearPostprocessRetainKeys(compiler));
        this.add(new ExpandIndexedInputs(compiler));
        // Needs the GC operators of MonotoneAnalyzer and the primary-key indexes of ExpandIndexedInputs.
        // Only an incremental compilation reports unbounded state
        if (options.languageOptions.incrementalize) {
            this.add(new FindUnboundedState(compiler));
        }
        this.add(new Conditional(compiler, new InsertWeightValidation(compiler),
                this.compiler.metadata::enforcePositiveInputs));
        this.add(new OptimizeWithGraph(compiler, g -> new FilterJoinVisitor(compiler, g)));
        this.add(new DeadCode(compiler, true));
        this.add(new Simplify(compiler).circuitRewriter(true));
        if (options.languageOptions.incrementalize) {
            this.add(new NoIntegralVisitor(compiler));
        }
        this.add(new ExpandHop(compiler));
        this.add(new RemoveDeindexOperators(compiler));
        this.add(new OptimizeWithGraph(compiler, g -> new RemoveNoops(compiler, g)));
        this.add(new RemoveIdentityOperators(compiler));
        this.add(new OptimizeWithGraph(compiler, g -> new ChainVisitor(compiler, g)));
        this.add(new OptimizeWithGraph(compiler,
                g -> new OptimizeProjections(compiler, false, g, operatorsAnalyzed)));
        // Second invocation, fuses aggregates and joins
        this.add(new FuseIntoArrayAgg(compiler));
        this.add(new SimplifyWaterline(compiler).circuitRewriter());
        this.add(new Simplify(compiler).circuitRewriter(true));
        this.add(new CSE(compiler));
        this.add(new ValidateRecursiveOperators(compiler));
        this.add(new LowerAsof(compiler, this::selectImplementation));
        this.add(new LowerCircuitVisitor(compiler));
        this.add(new AdjustSqlIndex(compiler).circuitRewriter(true));
        this.add(new OptimizeWithGraph(compiler, g -> new BalancedJoins(compiler, g), 1));
        this.add(new OptimizeWithGraph(compiler, g -> new ChainVisitor(compiler, g)));
        this.add(new ImplementChains(compiler));
        this.add(new ExpandCasts(compiler, this::selectImplementation));
        this.add(new CircuitRewriter(compiler, new SimplifyConditionals(compiler), false));
        this.add(new Simplify(compiler).getCircuitRewriter(true));
        this.add(new ImplementJoins(compiler));
        this.add(new RemoveViewOperators(compiler, true));
        this.add(new OptimizeWithGraph(compiler, g -> new PushDifferentialsUp(compiler, g)));
        this.add(new CSE(compiler));
        this.add(new CircuitRewriter(compiler, new InnerCSE(compiler), true, InnerCSE::process));
        this.add(new CreateRuntimeErrorWrappers(compiler).getCircuitRewriter(true));
        this.add(new OptimizeWithGraph(compiler, g -> new StrayGC(compiler, g)));
        // The canonical form is needed if we want the Merkle hashes to be "stable".
        this.add(new CanonicalForm(compiler).getCircuitRewriter(false));
        this.add(new ConstantViews(compiler));
        // A static spares the Rust code from rebuilding a constant on every call; the Gen-2 engine
        // evaluates a closure over a whole batch, and a constant kept inline leaves the closure
        // self-contained.
        this.add(new Conditional(compiler,
                new StaticDeclarations(compiler, new ImplementStatics(compiler, !options.ioOptions.multiCrates())),
                () -> !options.ioOptions.gen2));
        // From now on we cannot really change the graph anymore.

        // this.add(new TestSerialize(compiler));
        this.add(new CheckHints(compiler));
        this.add(new ComparatorDeclarations(compiler, new DeclareComparators(compiler)));
        // Before the Merkle hashes, so that they hash the circuit the Gen-2 engine reads
        this.add(new Conditional(compiler, new Gen2Passes(compiler), () -> options.ioOptions.gen2));
        this.add(new CompactNames(compiler));
        this.add(new MerkleHashes(compiler));
        this.add(new TagRegions(compiler));
        this.add(new CircuitStatistics(compiler));
        // The Gen-2 engine runs the chain aggregates and joins that Gen2Lowering replaces with
        // primitives, so the compiler does not lower its circuits yet; PrimitivesTests adds the
        // pass back.
        // TODO: re-enable once the Gen-2 engine runs the primitives.
        // this.add(new Conditional(compiler, new Gen2Lowering(compiler), () -> options.ioOptions.gen2));
    }

    private final RustCircuitPass.StreamValidator streamValidator = new RustCircuitPass.StreamValidator();

    /** Every pass must leave a circuit with consistent stream kinds; when the testing option
     * asks for it, the circuit must also survive a round trip through JSON. */
    @Override
    protected void afterPass(DBSPCircuit circuit) {
        if (this.compiler.options.ioOptions.rustOptimizerPasses)
            this.streamValidator.validate(circuit);
        else
            new ValidateStreamKinds(this.compiler).apply(circuit);
        if (this.compiler.options.ioOptions.checkSerialization)
            new TestSerialize(this.compiler).apply(circuit);
    }

    @Override
    public DBSPCircuit apply(DBSPCircuit input) {
        if (this.compiler.options.ioOptions.rustOptimizerPasses)
            return RustCircuitPass.withLiveSnapshots(() -> super.apply(input));
        return super.apply(input);
    }

    /** Optimize the circuit in {@code input}.  Takes the circuit out of {@code input} and keeps
     * no other reference, so the input circuit can be freed while the passes run. */
    public DBSPCircuit optimize(AtomicReference<DBSPCircuit> input) {
        DBSPCircuit result = this.apply(Objects.requireNonNull(input.getAndSet(null)));
        // A pass can stop before incrementalization after reporting a user error.
        // Its partial circuit need not satisfy the final optimizer invariant.
        if (this.compiler.hasErrors())
            return result;
        boolean requested = this.compiler.options.languageOptions.incrementalize;
        Utilities.enforce(result.incremental == requested, () -> "The circuit is " +
                (result.incremental ? "" : "not ") + "incremental, but the compilation " +
                (requested ? "requires" : "does not allow") + " an incremental circuit");
        return result;
    }

    /** Index of the {@code occurrence}-th pass of class {@code anchor}, counting from 1 */
    private int indexOf(Class<? extends CircuitTransform> anchor, int occurrence) {
        Utilities.enforce(occurrence >= 1, () -> "Occurrence " + occurrence + " is not positive");
        int seen = 0;
        for (int i = 0; i < this.passes.size(); i++) {
            if (!anchor.isInstance(this.passes.get(i)))
                continue;
            seen++;
            if (seen == occurrence)
                return i;
        }
        throw new InternalCompilerError("Only " + seen + " passes of class " + anchor.getSimpleName() +
                " in " + this.name + ", occurrence " + occurrence + " requested");
    }

    /** Insert {@code pass} before the first pass of class {@code anchor}, which must be present.
     * Testing hook: production code adds its passes in order and must not use it. */
    public void insertBefore(Class<? extends CircuitTransform> anchor, CircuitTransform pass) {
        this.insertBefore(anchor, 1, pass);
    }

    /** Insert {@code pass} before the {@code occurrence}-th pass of class {@code anchor}, counting
     * from 1; at least that many must be present.  Testing hook, like
     * {@link #insertBefore(Class, CircuitTransform)}. */
    public void insertBefore(Class<? extends CircuitTransform> anchor, int occurrence, CircuitTransform pass) {
        this.passes.add(this.indexOf(anchor, occurrence), pass);
    }

    /** Insert {@code pass} after the first pass of class {@code anchor}, which must be present.
     * Testing hook, like {@link #insertBefore(Class, CircuitTransform)}. */
    public void insertAfter(Class<? extends CircuitTransform> anchor, CircuitTransform pass) {
        this.insertAfter(anchor, 1, pass);
    }

    /** Insert {@code pass} after the {@code occurrence}-th pass of class {@code anchor}, counting
     * from 1; at least that many must be present.  Testing hook, like
     * {@link #insertBefore(Class, CircuitTransform)}. */
    public void insertAfter(Class<? extends CircuitTransform> anchor, int occurrence, CircuitTransform pass) {
        this.passes.add(this.indexOf(anchor, occurrence) + 1, pass);
    }
}
