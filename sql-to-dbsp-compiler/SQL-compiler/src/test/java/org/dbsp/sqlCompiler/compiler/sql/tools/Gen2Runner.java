package org.dbsp.sqlCompiler.compiler.sql.tools;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.util.RawValue;
import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSinkOperator;
import org.dbsp.sqlCompiler.circuit.operator.IInputOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.backend.ToJsonInnerVisitor;
import org.dbsp.sqlCompiler.compiler.backend.Gen2JsonVisitor;
import org.dbsp.sqlCompiler.compiler.backend.ToJsonOuterVisitor;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.ProgramIdentifier;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.RelColumnMetadata;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Gen2Lowering;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.util.ExplicitShuffle;
import org.dbsp.util.IdShuffle;
import org.dbsp.util.IndentStream;
import org.dbsp.util.JsonStream;
import org.dbsp.util.Linq;
import org.dbsp.util.Shuffle;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/** Runs test cases on the Gen-2 engine instead of compiling to Rust. */
public final class Gen2Runner {
    static final String ENV_VARIABLE = "GEN2_PATH";
    static final String PIPELINE_BINARY = "pipeline";
    static final String EXPANDER_BINARY = "ir-expander";
    /** The format of the data the pipeline ingests and its output connectors write. */
    static final String DATA_FORMAT = "arrow_ipc";
    static final int MAX_REPORTED_ROWS = 20;
    static final int MAX_PIPELINE_NAME_CHARS = 200;
    static final ObjectMapper MAPPER = Utilities.deterministicObjectMapper();

    @Nullable
    private static final Path BINARIES = binaries();
    @Nullable
    private static Engine engine;
    @Nullable
    private static RuntimeException engineStartFailure;

    private Gen2Runner() {}

    /** The {@code pipeline} and {@code ir-expander} processes that all tests in this JVM share,
     * and their work directory. */
    private record Engine(Gen2Pipeline pipeline, Gen2Expander expander, Path workDirectory) {
        void stop() {
            this.pipeline.stop();
            this.expander.stop();
        }
    }

    /** One table's change in a step: the table's name in the HTTP API, its column names, and
     * the change as the compiler's JSON IR of a Z-set literal. */
    private record Input(String table, List<String> columns, String changeJson) {}

    /** One step: the change of each table it feeds, the expected change of each view it checks,
     * and whether the pipeline compacts its state after the step.  The {@code outputs} key is
     * the number of the view's output connector, its value the change as JSON IR. */
    private record Step(List<Input> inputs, Map<Integer, String> outputs, boolean shouldCompact) {}

    @Nullable
    private static Path binaries() {
        String path = System.getenv(ENV_VARIABLE);
        return path == null || path.isEmpty() ? null : Paths.get(path).toAbsolutePath().normalize();
    }

    public static boolean isEnabled() {
        return BINARIES != null;
    }

    /** Compiles the program's IR for the Gen-2 engine, as the platform does. */
    static void adjustOptions(CompilerOptions options) {
        if (isEnabled()) {
            options.ioOptions.gen2 = true;
            options.languageOptions.ignoreOrderBy = true;
        }
    }

    /** Compiles the program.  When the runner is enabled the circuit is incremental, as the
     * platform compiles it, and the options stay as the test set them. */
    @Nullable
    static DBSPCircuit getFinalCircuit(DBSPCompiler compiler) {
        CompilerOptions.Language language = compiler.options.languageOptions;
        boolean isIncrementalTest = language.incrementalize;
        if (isEnabled() && compiler.options.ioOptions.gen2)
            language.incrementalize = true;
        try {
            return compiler.getFinalCircuit(false);
        } finally {
            language.incrementalize = isIncrementalTest;
        }
    }

    /** Runs {@code testCase} on the Gen-2 engine.
     * @throws AssertionError when a view's output differs from the expected change, or when
     *         the pipeline fails other than with the panic the case expects. */
    public static synchronized void run(TestCase testCase) {
        DBSPCompiler compiler = testCase.ccs.compiler;
        if (!compiler.options.ioOptions.gen2)
            throw new IllegalStateException("The test builds its own compiler without the Gen-2 options");
        DBSPCircuit circuit = testCase.ccs.circuit;
        if (!circuit.incremental)
            throw new IllegalStateException("The test compiles its circuit without BaseSQLTests.getCircuit");
        List<IInputOperator> sources = new ArrayList<>(circuit.sourceOperators.values());
        List<DBSPSinkOperator> sinks = new ArrayList<>(circuit.sinkOperators.values());
        List<DBSPSinkOperator> checked = new ArrayList<>();
        List<Step> steps = steps(testCase, sources, sinks, checked);

        Engine engine = engine();
        Path outputDirectory = engine.workDirectory.resolve("outputs");
        try {
            // Each test case starts with empty view output files.
            Gen2Pipeline.deleteRecursively(outputDirectory);
            Files.createDirectories(outputDirectory);
            String config = pipelineConfig(testCase, checked, outputDirectory);
            List<String> views = Linq.map(checked, sink -> sqlName(sink.metadata.viewName));
            runSteps(testCase, steps, views, outputDirectory, config, engine);
        } catch (IOException error) {
            throw new RuntimeException("Gen-2 run of " + testCase.javaTestName + ": " + error.getMessage(), error);
        }
    }

    private static void runSteps(TestCase testCase, List<Step> steps, List<String> views, Path outputDirectory,
                                 String config, Engine engine) throws IOException {
        Gen2Pipeline pipeline = engine.pipeline;
        try {
            pipeline.load(config);
            pipeline.waitUntilQuiet();
        } catch (Gen2Pipeline.EngineException error) {
            if (failedAsExpected(testCase, pipeline))
                return;
            throw new RuntimeException("Gen-2 pipeline did not load the program: " + error.getMessage()
                    + "\n" + error.logTail);
        }

        long[] offsets = new long[views.size()];
        List<String> differences = new ArrayList<>();
        for (int stepIndex = 0; stepIndex < steps.size(); stepIndex++) {
            Step step = steps.get(stepIndex);
            Map<String, byte[]> inputs = new LinkedHashMap<>();
            for (Input input : step.inputs) {
                Gen2Expander.Expanded expanded = engine.expander.expand(input.changeJson, input.columns);
                if (expanded.rows() > 0)
                    inputs.put(input.table, expanded.stream());
            }
            try {
                if (!inputs.isEmpty())
                    pipeline.runStep(inputs);
                for (int view = 0; view < views.size(); view++) {
                    byte[] produced = readFrom(outputFile(outputDirectory, view), offsets[view]);
                    offsets[view] += produced.length;
                    String expected = step.outputs.get(view);
                    if (expected == null)
                        continue;
                    List<String> rows = engine.expander.compare(expected, produced);
                    if (!rows.isEmpty())
                        differences.add(formatDifferences(stepIndex, views.get(view), rows));
                }
                if (step.shouldCompact)
                    pipeline.compact();
            } catch (Gen2Pipeline.EngineException error) {
                // A failed pipeline takes the next load; a dead or unreachable one needs a new process.
                boolean expected = failedAsExpected(testCase, pipeline);
                if (!pipeline.isAlive() || error.isUnreachable)
                    pipeline.stop();
                if (expected)
                    return;
                throw new AssertionError("Gen-2 step " + stepIndex + " failed: " + error.getMessage()
                        + "\n" + error.logTail);
            }
        }
        if (testCase.message != null)
            throw new AssertionError("Expected a panic containing '" + testCase.message
                    + "'; the Gen-2 pipeline did not fail");
        if (!differences.isEmpty())
            throw new AssertionError("Gen-2 output differs (+ only expected, - only produced):\n"
                    + String.join("\n", differences));
    }

    /** Whether the case expects the pipeline to fail, and it failed with the expected message. */
    private static boolean failedAsExpected(TestCase testCase, Gen2Pipeline pipeline) {
        String failure = pipeline.failureText();
        return testCase.message != null && failure.contains(testCase.message);
    }

    private static String formatDifferences(int stepIndex, String view, List<String> rows) {
        List<String> shown = rows.subList(0, Math.min(rows.size(), MAX_REPORTED_ROWS));
        StringBuilder text = new StringBuilder("step " + stepIndex + ", view " + view + ":");
        for (String row : shown)
            text.append("\n  ").append(row);
        if (rows.size() > shown.size())
            text.append("\n  ... ").append(rows.size() - shown.size()).append(" more");
        return text.toString();
    }

    /** The steps of the case.  Adds each view some step checks to {@code checked}, which
     * numbers the views' output connectors.  The engine runs the incremental circuit, so a
     * non-incremental case, which lists each step's whole tables and whole views, becomes an
     * incremental one: each step's inputs and outputs become their change since the previous step. */
    private static List<Step> steps(TestCase testCase, List<IInputOperator> sources,
                                    List<DBSPSinkOperator> sinks, List<DBSPSinkOperator> checked) {
        DBSPCompiler compiler = testCase.ccs.compiler;
        InputOutputChangeStream stream = testCase.ccs.stream;
        Shuffle inputShuffle = streamToCircuitOrder(stream.inputTables, Linq.map(sources, IInputOperator::getTableName));
        Shuffle outputShuffle = streamToCircuitOrder(stream.outputTables, Linq.map(sinks, sink -> sink.metadata.viewName));
        boolean isIncrementalTest = compiler.options.languageOptions.incrementalize;
        List<List<String>> columns = Linq.map(sources, source -> columnNames(compiler, source.getTableName()));

        List<Step> steps = new ArrayList<>();
        Change previousInputs = new Change();
        Change previousOutputs = new Change();
        for (IStreamCommand command : stream.commands) {
            if (command instanceof BlockForCompaction) {
                // A stream never starts with a compaction, so a step precedes it.
                Step previous = steps.remove(steps.size() - 1);
                steps.add(new Step(previous.inputs, previous.outputs, true));
                continue;
            }
            InputOutputChange change = (InputOutputChange) command;
            Change inputs = change.getInputs().shuffle(inputShuffle).simplify(compiler);
            Change outputs = change.getOutputs().shuffle(outputShuffle).simplify(compiler);
            if (!isIncrementalTest) {
                Change wholeInputs = inputs;
                Change wholeOutputs = outputs;
                inputs = inputs.minus(previousInputs);
                outputs = outputs.minus(previousOutputs);
                previousInputs = wholeInputs;
                previousOutputs = wholeOutputs;
            }
            steps.add(new Step(inputs(compiler, inputs, sources, columns),
                    outputs(compiler, outputs, sinks, checked), false));
        }
        return steps;
    }

    private static List<Input> inputs(DBSPCompiler compiler, Change inputs, List<IInputOperator> sources,
                                      List<List<String>> columns) {
        if (inputs.getSetCount() == 0)
            return List.of();
        if (inputs.getSetCount() != sources.size())
            throw new IllegalStateException("Step has " + inputs.getSetCount() + " input sets for "
                    + sources.size() + " tables");
        List<Input> result = new ArrayList<>();
        for (int index = 0; index < sources.size(); index++) {
            DBSPZSetExpression data = inputs.getSet(index).data();
            if (!data.isEmpty())
                result.add(new Input(sqlName(sources.get(index).getTableName()), columns.get(index),
                        asJson(compiler, data)));
        }
        return result;
    }

    /** The expected change of each view the step lists, as JSON IR, keyed by the number of the
     * view's output connector.  Adds a view to {@code checked} the first time a step lists it. */
    private static Map<Integer, String> outputs(DBSPCompiler compiler, Change outputs, List<DBSPSinkOperator> sinks,
                                                List<DBSPSinkOperator> checked) {
        if (outputs.getSetCount() == 0)
            return Map.of();
        List<DBSPSinkOperator> listed = sinks;
        // A step with fewer outputs than views leaves out the system views, as in the Rust tests.
        if (outputs.getSetCount() < sinks.size())
            listed = Linq.where(sinks, sink -> !sink.metadata.system);
        if (outputs.getSetCount() != listed.size())
            throw new IllegalStateException("Step has " + outputs.getSetCount() + " output sets for "
                    + listed.size() + " views");
        Map<Integer, String> result = new LinkedHashMap<>();
        for (int index = 0; index < listed.size(); index++) {
            DBSPSinkOperator sink = listed.get(index);
            if (!checked.contains(sink))
                checked.add(sink);
            result.put(checked.indexOf(sink), asJson(compiler, outputs.getSet(index).data()));
        }
        return result;
    }

    /** A test may list its tables or views in its own order; an empty list means circuit order. */
    private static Shuffle streamToCircuitOrder(List<String> streamOrder, List<ProgramIdentifier> circuitOrder) {
        if (streamOrder.isEmpty())
            return new IdShuffle(circuitOrder.size());
        return ExplicitShuffle.computePermutation(streamOrder, Linq.map(circuitOrder, ProgramIdentifier::name));
    }

    /** The table's column names as the engine matches them: a case-insensitive name in lower case. */
    private static List<String> columnNames(DBSPCompiler compiler, ProgramIdentifier table) {
        List<RelColumnMetadata> columns = compiler.metadata.getTableDescription(table).getColumns();
        return Linq.map(columns, column -> column.getName().isQuoted()
                ? column.getName().name() : column.getName().name().toLowerCase(Locale.ROOT));
    }

    /** The name as the pipeline's HTTP API spells it: a quoted identifier keeps its quotes. */
    static String sqlName(ProgramIdentifier identifier) {
        return identifier.isQuoted() ? "\"" + identifier.name() + "\"" : identifier.name();
    }

    private static String asJson(DBSPCompiler compiler, DBSPZSetExpression zset) {
        IndentStream stream = new IndentStream(new StringBuilder());
        stream.setIndentAmount(0);
        ToJsonInnerVisitor visitor = new ToJsonInnerVisitor(compiler, new JsonStream(stream), 1);
        visitor.apply(zset);
        return visitor.getJsonString();
    }

    /** The configuration a platform would give the pipeline. */
    private static String pipelineConfig(TestCase testCase, List<DBSPSinkOperator> checked, Path outputDirectory)
            throws IOException {
        ObjectNode outputs = MAPPER.createObjectNode();
        for (int index = 0; index < checked.size(); index++) {
            ObjectNode connector = outputs.putObject("view" + index);
            connector.put("stream", sqlName(checked.get(index).metadata.viewName));
            ObjectNode transport = connector.putObject("transport");
            transport.put("name", "file_output");
            transport.putObject("config").put("path", outputFile(outputDirectory, index).toString());
            ObjectNode format = connector.putObject("format");
            format.put("name", DATA_FORMAT);
            format.putObject("config");
        }
        String name = testCase.javaTestName;
        ObjectNode config = MAPPER.createObjectNode();
        config.put("name", name.substring(0, Math.min(name.length(), MAX_PIPELINE_NAME_CHARS)));
        config.put("workers", 1);
        // The steps write the table `now` themselves, as the tests of the static engine do, so
        // the controller's clock stays off.
        config.putObject("dev_tweaks").put("gen2_wall_clock", false);
        config.set("program_ir", programIr(testCase.ccs));
        config.putObject("inputs");
        config.set("outputs", outputs);
        return MAPPER.writeValueAsString(config);
    }

    /** The configuration's {@code program_ir}, as the platform composes it from the compiler's
     * {@code --dataflow}, {@code -js}, and {@code --gen2} outputs, which describe the lowered
     * circuit.  The circuit IR is spliced in as written: parsing it would round decimals that
     * do not fit a double. */
    private static ObjectNode programIr(CompilerCircuitStream ccs) throws IOException {
        DBSPCircuit lowered = new Gen2Lowering(ccs.compiler).apply(ccs.circuit);
        StringBuilder dataflow = new StringBuilder();
        ccs.compiler.getDataflow(dataflow, lowered);
        ToJsonOuterVisitor visitor = Gen2JsonVisitor.create(ccs.compiler, 1);
        visitor.apply(lowered);
        ObjectNode result = MAPPER.createObjectNode();
        result.set("mir", MAPPER.readTree(dataflow.toString()).get("mir"));
        result.set("program_schema", ccs.compiler.metadata.asJson());
        result.putRawValue("circuit_ir", new RawValue(visitor.getJsonString()));
        return result;
    }

    private static Path outputFile(Path outputDirectory, int view) {
        return outputDirectory.resolve("view" + view);
    }

    /** What the file holds past {@code offset}: the view's output since the previous step. */
    private static byte[] readFrom(Path file, long offset) throws IOException {
        if (!Files.exists(file))
            return new byte[0];
        byte[] produced = Files.readAllBytes(file);
        return Arrays.copyOfRange(produced, (int) offset, produced.length);
    }

    private static synchronized Engine engine() {
        if (engineStartFailure != null)
            throw engineStartFailure;
        if (engine == null) {
            try {
                Path binaries = Objects.requireNonNull(BINARIES, ENV_VARIABLE + " is not set");
                // Under the build directory, so a clean removes the logs.
                Path workDirectory = Files.createTempDirectory(
                        Files.createDirectories(Paths.get("target", "gen2")), "run-").toAbsolutePath();
                buildEngineBinaries(binaries, workDirectory);
                engine = new Engine(new Gen2Pipeline(binaries.resolve(PIPELINE_BINARY), workDirectory),
                        new Gen2Expander(binaries.resolve(EXPANDER_BINARY), workDirectory), workDirectory);
                Engine started = engine;
                Runtime.getRuntime().addShutdownHook(new Thread(started::stop));
                System.err.println("Gen-2 runner: binaries in " + binaries + ", logs in " + workDirectory);
            } catch (IOException | InterruptedException | RuntimeException error) {
                engineStartFailure = new IllegalStateException("Cannot start the Gen-2 engine: " + error.getMessage(), error);
                throw engineStartFailure;
            }
        }
        return engine;
    }

    /** Builds the binaries when {@code binaries} is a Cargo target directory. */
    private static void buildEngineBinaries(Path binaries, Path workDirectory) throws IOException, InterruptedException {
        Path target = binaries.getParent();
        Path workspace = target == null ? null : target.getParent();
        boolean isCargoTarget = target != null && workspace != null
                && target.getFileName().toString().equals("target")
                && Files.isRegularFile(workspace.resolve("Cargo.toml"));
        if (isCargoTarget) {
            String profile = binaries.getFileName().toString();
            List<String> command = List.of("cargo", "build", "--profile", profile.equals("debug") ? "dev" : profile,
                    "-p", "crucible", "--bin", PIPELINE_BINARY, "-p", "ir-expander", "--bin", EXPANDER_BINARY,
                    // The runner sends its input as `arrow_ipc`, a format that only test builds accept.
                    "--features", "crucible/test-formats");
            Path log = workDirectory.resolve("cargo-build.log");
            System.err.println("Gen-2 runner: " + String.join(" ", command) + " in " + workspace + " (log: " + log + ")");
            ProcessBuilder builder = new ProcessBuilder(command)
                    .directory(workspace.toFile())
                    .redirectErrorStream(true)
                    .redirectOutput(log.toFile());
            // A CARGO_TARGET_DIR from the environment would build the binaries somewhere else.
            builder.environment().put("CARGO_TARGET_DIR", target.toString());
            Process cargo = builder.start();
            if (cargo.waitFor() != 0)
                throw new IllegalStateException("building the binaries failed:\n"
                        + Files.readString(log, StandardCharsets.UTF_8));
        }
        for (String binary : List.of(PIPELINE_BINARY, EXPANDER_BINARY))
            if (!Files.isExecutable(binaries.resolve(binary)))
                throw new IllegalStateException(ENV_VARIABLE + " has no executable '" + binary + "': " + binaries);
    }
}
