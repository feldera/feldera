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

package org.dbsp.sqlCompiler.compiler.sql.tools;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.backend.rust.RustFileWriter;
import org.dbsp.sqlCompiler.compiler.backend.rust.RustWriter;
import org.dbsp.sqlCompiler.compiler.backend.rust.StubsWriter;
import org.dbsp.sqlCompiler.compiler.backend.rust.multi.MultiCrates;
import org.dbsp.sqlCompiler.compiler.backend.rust.multi.MultiCratesWriter;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.SqlToRelCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.optimizer.CalciteOptimizer;
import org.dbsp.sqlCompiler.compiler.sql.MultiCrateTests;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitPostfix;
import org.dbsp.sqlCompiler.compiler.visitors.outer.LowerCircuitVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity.MonotoneAnalyzer;
import org.dbsp.sqlCompiler.ir.DBSPFunction;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.util.IndentStream;
import org.dbsp.util.Linq;
import org.dbsp.util.Logger;
import org.dbsp.util.Utilities;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.AssumptionViolatedException;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.rules.TestName;
import org.junit.rules.TestRule;
import org.junit.rules.TestWatcher;
import org.junit.runner.Description;
import org.junit.runners.model.Statement;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.function.Predicate;
import java.util.regex.Pattern;

/** Base class for SQL-based tests: collects all tests that generate Rust from a single derived class
 * and generates a single Rust file. */
public class BaseSQLTests {
    public static final String CARGO_LOCK = "Cargo.lock";

    // Debugging: set to true to only compile SQL
    public static final boolean skipRust = false;
    // Debugging: set to only accept some tests
    public static final Predicate<CompilerCircuitStream> acceptTest = x -> true;

    public static void setupCargoLock() throws IOException {
        Files.copy(Path.of(BaseSQLTests.PROJECT_DIRECTORY, "..", BaseSQLTests.CARGO_LOCK),
                Path.of(BaseSQLTests.RUST_DIRECTORY, "..", BaseSQLTests.CARGO_LOCK),
                StandardCopyOption.REPLACE_EXISTING);
    }

    /** Override this method to prepare the tables on
     * which the tests are built. */
    public void prepareInputs(DBSPCompiler compiler) {}

    public CompilerCircuitStream getCCS(String sql) {
        DBSPCompiler compiler = this.testCompiler();
        this.prepareInputs(compiler);
        compiler.submitStatementsForCompilation(sql);
        return new CompilerCircuitStream(compiler, this);
    }

    public CompilerCircuitStream getCCS(DBSPCompiler compiler) {
        return new CompilerCircuitStream(compiler, this);
    }

    public DBSPCompiler chattyCompiler() {
        DBSPCompiler compiler = this.testCompiler();
        compiler.options.languageOptions.throwOnError = false;
        compiler.options.ioOptions.quiet = false;
        return compiler;
    }

    public CompilerCircuit getCC(String sql) {
        DBSPCompiler compiler = this.testCompiler();
        this.prepareInputs(compiler);
        compiler.submitStatementsForCompilation(sql);
        return new CompilerCircuit(compiler);
    }

    public CompilerCircuitStream getCCS(String sql, List<String> inputs, List<String> outputs) {
        DBSPCompiler compiler = this.testCompiler();
        this.prepareInputs(compiler);
        compiler.submitStatementsForCompilation(sql);
        return new CompilerCircuitStream(compiler, inputs, outputs, this);
    }

    @SuppressWarnings("unused")
    public static void showPlan() {
        Logger.INSTANCE.setLoggingLevel(SqlToRelCompiler.class, 2);
    }

    @SuppressWarnings("unused")
    public static void showCalciteOptimizer() {
        Logger.INSTANCE.setLoggingLevel(CalciteOptimizer.class, 2);
    }

    @SuppressWarnings("unused")
    public static void instrumentApply() {
        Logger.INSTANCE.setLoggingLevel(LowerCircuitVisitor.class, 2);
    }

    @SuppressWarnings("unused")
    public static void showMonotone() {
        Logger.INSTANCE.setLoggingLevel(MonotoneAnalyzer.class, 2);
    }

    @SuppressWarnings("unused")
    public static void showFinal() {
        Logger.INSTANCE.setLoggingLevel(DBSPCompiler.class, 1);
    }

    @SuppressWarnings("unused")
    public static void showFinalVerbose(int verbosity) {
        Logger.INSTANCE.setLoggingLevel(DBSPCompiler.class, verbosity);
    }

    /** Run a query that is expected to fail in compilation.
     * @param query             Query to run.
     * @param messageFragment   This fragment should appear in the error message. */
    public void queryFailingInCompilation(String query, String messageFragment) {
        this.statementsFailingInCompilation("CREATE VIEW VV AS " + query, messageFragment);
    }

    static boolean matches(String messages, String expected, boolean isRegex) {
        return isRegex
                ? Pattern.compile(".*" + expected + ".*", Pattern.DOTALL).matcher(messages).matches()
                : messages.contains(expected);
    }

    void shouldMatch(String messages, String regex, boolean isRegex) {
        if (!matches(messages, regex, isRegex))
            Assert.fail("Error message\n" + Utilities.singleQuote(messages) +
                    "\ndoes not contain the expected fragment\n" +
                    Utilities.singleQuote(regex));
    }

    /** Run one or more statements that are expected to fail in compilation.
     * @param statements Statements to compile.
     * @param regex      Regular expression that should match the error message. */
    public void statementsFailingInCompilation(String statements, String regex, boolean isRegex) {
        DBSPCompiler compiler = this.compileForErrorAssertions(statements);
        if (compiler.messages.exitCode == 0) {
            throw new RuntimeException("Program was expected to fail: " + statements);
        } else {
            String message = compiler.messages.toString();
            this.shouldMatch(message, regex, isRegex);
            DiagnosticExporter.record(this, compiler, regex, isRegex,
                    DiagnosticExporter.AssertionKind.COMPILATION_ERROR, message);
        }
    }

    private DBSPCompiler compileForErrorAssertions(String statements) {
        DBSPCompiler compiler = this.testCompiler();
        compiler.options.languageOptions.throwOnError = false;
        this.prepareInputs(compiler);
        compiler.submitStatementsForCompilation(statements);
        compiler.getFinalCircuit(true);
        return compiler;
    }

    public void statementsFailingInCompilation(String statements, String substring) {
        Utilities.enforce(!substring.isEmpty(), () -> "Missing expected error string in test");
        this.statementsFailingInCompilation(statements, substring, false);
    }

    public record Diagnostic(boolean warning, String errorType, int line, int column, String snippet) {
        public static Diagnostic error(String errorType, int line, int column, String snippet) {
            return new Diagnostic(false, errorType, line, column, snippet);
        }
    }

    /** As {@link #statementsFailingInCompilation(String, Diagnostic, Diagnostic...)};
     * the error text must also contain {@code messageFragment}. */
    public void statementsFailingInCompilation(
            String statements, String messageFragment, Diagnostic first, Diagnostic... rest) {
        String messages = this.checkDiagnostics(statements, first, rest);
        this.shouldMatch(messages, messageFragment, false);
    }

    /** Assert a failed compilation and all of its ordered C0 diagnostics. */
    public void statementsFailingInCompilation(String statements, Diagnostic first, Diagnostic... rest) {
        this.checkDiagnostics(statements, first, rest);
    }

    /** @return The text of all messages, for assertions on their bodies. */
    private String checkDiagnostics(String statements, Diagnostic first, Diagnostic... rest) {
        DBSPCompiler compiler = this.compileForErrorAssertions(statements);
        String rendered = compiler.messages.toString();
        Assert.assertNotEquals(rendered, 0, compiler.messages.exitCode);
        var expected = new ArrayList<Diagnostic>(1 + rest.length);
        expected.add(first);
        expected.addAll(List.of(rest));
        var actual = compiler.messages.messages.stream().map(message ->
                new Diagnostic(message.warning, message.errorType, message.range.start.line,
                        message.range.start.column, compiler.sources.getFragment(message.range, true))).toList();
        Assert.assertEquals(expected, actual);
        DiagnosticExporter.recordDirect(DiagnosticAssertions.Target.STRUCTURED_ERRORS, "equals", expected, actual);
        DiagnosticExporter.record(this, compiler, first.errorType(), false,
                DiagnosticExporter.AssertionKind.COMPILATION_ERROR, rendered);
        return rendered;
    }

    /** Cargo features that make the optional dependencies of the 'temp' crate available. */
    static final String OPTIONAL_FEATURES = "catalog,adapterlib";

    public static void compileAndTestRust(boolean quiet) throws IOException, InterruptedException {
        assumeRustBackend();
        if (!BaseSQLTests.skipRust) {
            BaseSQLTests.setupCargoLock();
            Utilities.compileAndTestRust(
                    BaseSQLTests.RUST_DIRECTORY, quiet, "--features", OPTIONAL_FEATURES);
        }
    }

    public static void compileAndCheckRust(boolean quiet) throws IOException, InterruptedException {
        assumeRustBackend();
        if (!BaseSQLTests.skipRust) {
            BaseSQLTests.setupCargoLock();
            Utilities.compileAndCheckRust(BaseSQLTests.RUST_DIRECTORY, quiet, OPTIONAL_FEATURES);
        }
    }

    public record Warning(String errorType, int line, int column, String snippet) {}

    /** As {@link #shouldWarn(String, Warning...)};
     * the warning text must also contain {@code messageFragment}. */
    public void shouldWarn(String statements, String messageFragment, Warning... expected) {
        String messages = this.checkWarnings(statements, expected);
        this.shouldMatch(messages, messageFragment, false);
    }

    /** Assert the ordered C0 diagnostic fields for a successful compilation. */
    public void shouldWarn(String statements, Warning... expected) {
        this.checkWarnings(statements, expected);
    }

    /** @return The text of all messages, for assertions on their bodies. */
    private String checkWarnings(String statements, Warning... expected) {
        DBSPCompiler compiler = this.testCompiler();
        compiler.options.languageOptions.throwOnError = false;
        this.prepareInputs(compiler);
        compiler.submitStatementsForCompilation(statements);
        getCircuit(compiler);
        Assert.assertEquals(compiler.messages.toString(), 0, compiler.messages.exitCode);
        var actual = compiler.messages.messages.stream().map(message -> {
            Assert.assertTrue(message.toString(), message.warning);
            return new Warning(message.errorType, message.range.start.line, message.range.start.column,
                    compiler.sources.getFragment(message.range, true));
        }).toList();
        Assert.assertEquals(List.of(expected), actual);
        DiagnosticExporter.recordDirect(DiagnosticAssertions.Target.STRUCTURED_WARNINGS, "equals",
                List.of(expected), actual);
        // CompilerMessages.toString() omits warnings in quiet mode.
        return compiler.messages.messages.toString();
    }

    @Rule
    public TestName currentTestName = new TestName();

    protected String currentTestInformation = "";

    @Rule
    public TestWatcher testWatcher = new TestWatcher() {
        @Override
        protected void starting(final Description description) {
            String methodName = description.getMethodName();
            String className = description.getClassName();
            className = className.substring(className.lastIndexOf('.') + 1);
            BaseSQLTests.this.currentTestInformation  = className + "#" + methodName;
        }
    };

    /** The cases the running test registered for the Gen-2 engine. */
    final List<TestCase> gen2Cases = new ArrayList<>();
    @Nullable final CorpusExporter corpusExporter = CorpusExporter.fromSystemProperties();

    /** Whether this test contributes cases to the differential corpus. */
    protected final boolean exportsCorpus() {
        return this.corpusExporter != null;
    }

    /** Skips the test if the test or its class is marked {@link NeedsSupport}. */
    static void assumeSupported(Description description) {
        NeedsSupport needs = description.getAnnotation(NeedsSupport.class);
        Class<?> testClass = description.getTestClass();
        if (needs == null && testClass != null)
            needs = testClass.getAnnotation(NeedsSupport.class);
        if (needs == null)
            return;
        String reason = needs.value().isEmpty() ? "" : ": " + needs.value();
        throw new AssumptionViolatedException("Needs support" + reason);
    }

    /** Runs a test using the gen2 runner. */
    @Rule
    public final TestRule gen2Run = (base, description) -> new Statement() {
        @Override
        public void evaluate() throws Throwable {
            if (Gen2Runner.isEnabled()) {
                assumeSupported(description);
            }
            try {
                base.evaluate();
            } catch (Throwable failure) {
                if (BaseSQLTests.this.corpusExporter != null) {
                    try {
                        BaseSQLTests.this.corpusExporter.finish(
                                description.getClassName() + "#" + description.getMethodName(), failure);
                    } catch (Throwable exportFailure) {
                        failure.addSuppressed(exportFailure);
                    }
                }
                throw failure;
            }
            if (BaseSQLTests.this.corpusExporter != null)
                BaseSQLTests.this.corpusExporter.finish(
                        description.getClassName() + "#" + description.getMethodName(), null);
            if (!CorpusExporter.exportOnly())
                for (TestCase testCase : BaseSQLTests.this.gen2Cases)
                    Gen2Runner.run(testCase);
        }
    };

    /** Skips the calling test under the Gen-2 runner, which runs no Rust code. */
    public static void assumeRustBackend() {
        Assume.assumeFalse("Corpus-only export does not execute Rust code", CorpusExporter.exportOnly());
        Assume.assumeFalse("The Gen-2 runner runs no Rust code", Gen2Runner.isEnabled());
    }

    public static final String PROJECT_DIRECTORY = "..";
    public static final String RUST_DIRECTORY = PROJECT_DIRECTORY + "/temp/src";
    public static final String RUST_MULTI_DIRECTORY = PROJECT_DIRECTORY + "/multi";
    public static final String TEST_FILE_PATH = RUST_DIRECTORY + "/lib.rs";

    public static int testsExecuted = 0;
    public static int testsChecked = 0;

    /** Collect here all the tests to run and execute them using a single Rust compilation. */
    static final List<TestCase> testsToRun = new ArrayList<>();

    @BeforeClass
    public static void prepareTests() {
        testsToRun.clear();
        SqlIoTest.cachedChangeList.clear();
    }

    public static Path getTestFilePath() {
        return Paths.get(TEST_FILE_PATH);
    }

    public static File createInputFile(File file, String contents) throws IOException {
        file.deleteOnExit();
        PrintWriter script = new PrintWriter(file, StandardCharsets.UTF_8);
        script.println(contents);
        script.close();
        return file;
    }

    public static File createInputScript(String contents) throws IOException {
        File result = File.createTempFile("script", ".sql", new File(RUST_DIRECTORY));
        return createInputFile(result, contents);
    }

    public static void createEmptyStubs() {
        Utilities.createEmptyFile(Paths.get(RUST_DIRECTORY, DBSPCompiler.STUBS_FILE_NAME));
    }

    /** Runs all the tests from the testsToRun list. */
    @AfterClass
    public static void runAllTests() throws IOException, InterruptedException {
        if (testsToRun.isEmpty())
            return;

        List<TestCase> toRun = Linq.where(testsToRun, TestCase::hasData);
        List<TestCase> toCheck = Linq.where(testsToRun, testCase -> !testCase.hasData());
        DBSPCompiler compiler = testsToRun.get(0).ccs.compiler;

        int testNumber = runTests(toRun, 0, compiler, false);
        runTests(toCheck, testNumber, compiler, true);
        testsToRun.clear();
    }

    static int runTests(List<TestCase> toRun, int testNumber, DBSPCompiler compiler, boolean check)
            throws IOException, InterruptedException {
        if (toRun.isEmpty())
            return testNumber;

        boolean multiCrates = compiler.options.ioOptions.multiCrates();
        HashMap<Long, DBSPFunction> inputFunctions = new HashMap<>();
        PrintStream outputStream = null;
        RustWriter writer;
        final String directory;
        final String executionDirectory;
        Path stubsDir;
        String testCrate = "";

        if (!multiCrates) {
            outputStream = new PrintStream(Files.newOutputStream(getTestFilePath()));
            // We do not need to run the LateMaterializations
            writer = new RustFileWriter(new CircuitPostfix(compiler));
            writer.setOutputBuilder(new IndentStream(outputStream));
            directory = RUST_DIRECTORY;
            executionDirectory = ".";
            stubsDir = Paths.get(directory);
            createEmptyStubs();
            Utilities.createEmptyFile(Paths.get(directory, DBSPCompiler.UDF_FILE_NAME));
        } else {
            directory = RUST_MULTI_DIRECTORY;
            executionDirectory = "../..";
            MultiCratesWriter multiWriter = new MultiCratesWriter(directory, "x", true);
            testCrate = MultiCratesWriter.getTestName();
            writer = multiWriter;
            stubsDir = multiWriter.stubsDirectory();

            // Make sure there is no stray udf.rs file from a previous test
            Path path = Paths.get(BaseSQLTests.RUST_MULTI_DIRECTORY + "/crates",
                    MultiCrates.FILE_PREFIX + "x_globals", "src", DBSPCompiler.UDF_FILE_NAME);
            File udfFile = path.toFile();
            Utilities.deleteFile(udfFile, true);
        }
        StubsWriter stubsWriter = new StubsWriter(stubsDir.resolve(DBSPCompiler.STUBS_FILE_NAME));

        // Map from Change id to function that generates the change
        for (TestCase test : toRun) {
            if (!test.ccs.compiler.options.same(compiler.options))
                throw new RuntimeException("Test " + Utilities.singleQuote(toRun.get(0).javaTestName) +
                        " and " + Utilities.singleQuote(test.javaTestName) +
                        " are not compiled with the same options: "
                        + test.ccs.compiler.options.diff(compiler.options));
            test.ccs.circuit.setName("circuit" + testNumber);
            List<DBSPFunction> testers = test.createTesterCode(testNumber, directory, executionDirectory, inputFunctions);
            writer.add(test.ccs.circuit);
            if (multiCrates) {
                stubsWriter.add(test.ccs.circuit);
            }
            for (var tester: testers)
                if (acceptTest.test(test.ccs))
                    writer.addTest(tester);
            if (check)
                BaseSQLTests.testsChecked++;
            else
                BaseSQLTests.testsExecuted++;
            testNumber++;
        }
        writer.write(compiler);
        if (outputStream != null)
            outputStream.close();
        stubsWriter.write(compiler);
        if (!skipRust) {
            if (multiCrates) {
                MultiCrateTests.setupCargoLock();
            } else {
                BaseSQLTests.setupCargoLock();
            }
            boolean catalogFeature = !multiCrates && !compiler.options.ioOptions.emitHandles;
            String features = catalogFeature ? "catalog" : "";
            if (check) {
                Utilities.compileAndCheckRust(directory, true, features, testCrate);
            } else {
                List<String> extraArgs = new ArrayList<>();
                if (!features.isEmpty()) {
                    extraArgs.add("--features");
                    extraArgs.add(features);
                }
                if (!testCrate.isEmpty()) {
                    extraArgs.add("--package");
                    extraArgs.add(testCrate);
                }
                Utilities.compileAndTestRust(directory, true, extraArgs.toArray(new String[0]));
            }
        }

        return testNumber;
    }

    void runOneTestCase(CompilerCircuitStream ccs) {
        ccs.compiler.messages.show(System.err);
        if (ccs.compiler.messages.exitCode != 0)
            throw new RuntimeException("Compilation failed");
        this.runOneTestCase(new TestCase(this.currentTestInformation, this.currentTestInformation, ccs, null));
    }

    /** Runs the case on the Gen-2 engine when {@code GEN2_PATH} is set, after the test's body;
     * otherwise it joins the class's Rust test crate. */
    void runOneTestCase(TestCase test) {
        if (this.corpusExporter != null)
            this.corpusExporter.register(test);
        if (CorpusExporter.exportOnly())
            return;
        if (Gen2Runner.isEnabled())
            this.gen2Cases.add(test);
        else
            testsToRun.add(test);
    }

    /** Add a test case without inputs */
    public void compileRustTestCase(String statements) {
        this.getCCS(statements);
    }

    protected void addFailingRustTestCase(String message, CompilerCircuitStream ccs) {
        this.runOneTestCase(new TestCase(this.currentTestInformation, this.currentTestInformation, ccs, message));
        // The corpus snapshots diagnostics before showErrors clears them.
        ccs.showErrors();
    }

    void ciOptions(CompilerOptions options) {
        // Set to compile to multiple crates; the Gen-2 engine runs the circuit IR, which has none.
        if (Utilities.inCI() && !Gen2Runner.isEnabled())
            options.ioOptions.crates = "x";
    }

    public CompilerOptions testOptions() {
        CompilerOptions options = new CompilerOptions();
        this.ciOptions(options);
        options.ioOptions.testing = true;
        options.languageOptions.throwOnError = true;
        options.languageOptions.generateInputForEveryTable = true;
        options.ioOptions.quiet = true;
        options.ioOptions.emitHandles = true;
        if (!options.ioOptions.multiCrates())
            // Comments can interfere with multi-crates, generating hash collisions
            options.ioOptions.verbosity = 2;
        options.languageOptions.incrementalize = false;
        options.languageOptions.unrestrictedIOTypes = true;
        options.languageOptions.optimizationLevel = 2;
        return options;
    }

    /** Return the default compiler used for testing. */
    public final DBSPCompiler testCompiler() {
        CompilerOptions options = this.testOptions();
        Gen2Runner.adjustOptions(options);
        return new DBSPCompiler(options);
    }

    public static DBSPCircuit getCircuit(DBSPCompiler compiler) {
        DBSPCircuit circuit = Gen2Runner.getFinalCircuit(compiler);
        if (circuit == null) {
            compiler.showErrors(System.err);
            throw new RuntimeException("No circuit produced");
        }
        return circuit;
    }

    protected InputOutputChangeStream streamWithEmptyChanges() {
        return new InputOutputChangeStream().addChange(
                new InputOutputChange(new Change(), new Change()));
    }

    protected void runtimeFail(String query, String message, InputOutputChangeStream data) {
        query = "CREATE VIEW V AS " + query;
        DBSPCompiler compiler = this.testCompiler();
        this.prepareInputs(compiler);
        compiler.submitStatementForCompilation(query);
        new CompilerCircuitStream(compiler, data, this, message);
    }

    /** Run a test that fails at runtime with a panic matching {@code message}.
     *
     * @param compiler compiler
     * @param script   DML statements (INSERT/REMOVE) that trigger the panic
     * @param message  expected substring of the panic message */
    protected void runtimeFail(DBSPCompiler compiler, String script, String message) {
        CompilerCircuitStream ccs = new CompilerCircuitStream(compiler, this, message);
        Change input = ccs.toChange(script);
        ccs.addPair(input, new Change());
    }

    /** Run a test that fails at runtime without needing any inputs */
    protected void runtimeConstantFail(String query, String message) {
        this.runtimeFail(query, message, this.streamWithEmptyChanges());
    }

    protected CompilerCircuitStream getCCS(DBSPCompiler compiler, InputOutputChangeStream streams) {
        return new CompilerCircuitStream(compiler, streams, this);
    }

    protected CompilerCircuitStream getCCSFailing(DBSPCompiler compiler, String message) {
        return new CompilerCircuitStream(compiler, this, message);
    }

    /** Convert a positive Z-set to a script for inserting in a database */
    public static String zsetToDBScript(String table, DBSPZSetExpression expression) {
        if (expression.isEmpty())
            return "";
        StringBuilder builder = new StringBuilder();
        builder.append("INSERT INTO ")
                .append(table)
                .append(" VALUES");
        boolean first = true;
        for (var entry: expression.data.entrySet()) {
            Long weight = entry.getValue();
            Utilities.enforce(weight != null && weight > 0);
            for (long l = 0; l < weight; l++) {
                if (!first)
                    builder.append(", ");
                first = false;
                builder.append("(");
                DBSPTupleExpression tuple = entry.getKey().to(DBSPTupleExpression.class);
                for (int i = 0; i < tuple.size(); i++) {
                    if (i > 0)
                        builder.append(", ");
                    builder.append(tuple.field(i).to(DBSPLiteral.class).toSqlString());
                }
                builder.append(")");
            }
        }
        builder.append(";");
        return builder.toString();
    }
}
