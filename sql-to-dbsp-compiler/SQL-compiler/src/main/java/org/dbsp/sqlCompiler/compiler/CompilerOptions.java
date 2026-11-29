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

package org.dbsp.sqlCompiler.compiler;

import com.beust.jcommander.DynamicParameter;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.ParametersDelegate;
import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.sql.parser.SqlParserUtil;
import org.dbsp.sqlCompiler.compiler.errors.SourcePositionRange;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.ProgramIdentifier;
import org.dbsp.util.IDiff;
import org.dbsp.util.IValidate;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.HashMap;
import java.util.Map;

/** Command-line options for the SQL compiler */
@SuppressWarnings("CanBeFinal")
// These fields cannot be final, since JCommander writes them through reflection.
public class CompilerOptions implements IDiff<CompilerOptions>, IValidate {
    /** Options related to the language compiled. */
    @SuppressWarnings("CanBeFinal")
    public static class Language implements IDiff<Language>, IValidate {
        /** If true the compiler should generate an incremental streaming circuit. */
        @Parameter(names = "-i", description = "Generate an incremental circuit")
        public boolean incrementalize = false;
        @Parameter(names = "-O", description = "Optimization level (0, 1, or 2)")
        public int optimizationLevel = 2;
        /** Useful for development */
        public boolean throwOnError = false;
        @Parameter(names = "--alltables", description = "Generate an input for each CREATE TABLE, even if the table is not used by any view")
        public boolean generateInputForEveryTable = false;
        @Parameter(names = "--ignoreOrder",
                description = "Ignore ORDER BY clauses at the end")
        public boolean ignoreOrderBy = false;
        @Parameter(names = "--outputsAreSets",
                description = "Ensure that outputs never contain duplicates")
        public boolean outputsAreSets = false;
        @Parameter(names = "--streaming",
                description = "Compiling a streaming program, where only inserts are allowed")
        public boolean streaming = false;
        @Parameter(names = "--lenient",
                description = "Lenient SQL validation.  If true it allows duplicate column names in a view.")
        public boolean lenient = false;
        @Parameter(names = "--no-restrict-io",
                description = "Do not restrict the types of columns allowed in tables and views")
        public boolean unrestrictedIOTypes = false;
        @Parameter(names = "--unaryPlusNoop",
                description = "Compile unary plus into a no-operation; similar to sqlite")
        public boolean unaryPlusNoop = false;
        /** Rewrite CTE queries to use local views instead.
         * Hidden: intended for testing and debugging. */
        @Parameter(names = "--cteViews", hidden = true,
                description = "Convert each top-level common table expression (WITH) in a view into a LOCAL VIEW")
        public boolean cteViews = false;

        public boolean same(Language language) {
            // Only compare fields that matter.
            return this.incrementalize == language.incrementalize &&
                    this.ignoreOrderBy == language.ignoreOrderBy &&
                    this.outputsAreSets == language.outputsAreSets &&
                    this.unaryPlusNoop == language.unaryPlusNoop;
        }

        @Override
        public String toString() {
            return "Language{" +
                    "\n\tcteViews=" + this.cteViews +
                    ",\n\tgenerateInputForEveryTable=" + this.generateInputForEveryTable +
                    ",\n\tignoreOrderBy=" + this.ignoreOrderBy +
                    ",\n\tincrementalize=" + this.incrementalize +
                    ",\n\tlenient=" + this.lenient +
                    ",\n\toptimizationLevel=" + this.optimizationLevel +
                    ",\n\toutputsAreSets=" + this.outputsAreSets +
                    ",\n\tthrowOnError=" + this.throwOnError +
                    ",\n\tunaryPlusNoop=" + this.unaryPlusNoop +
                    ",\n\tunrestrictedIOTypes=" + this.unrestrictedIOTypes +
                    '}';
        }

        @Override
        public boolean validate(IErrorReporter reporter) {
            return true;
        }

        @Override
        public String diff(Language other) {
            if (this.same(other))
                return "";
            StringBuilder result = new StringBuilder();
            result.append("Language{");
            if (this.incrementalize != other.incrementalize)
                result.append("incrementalize=")
                        .append(this.incrementalize)
                        .append("!=")
                        .append(other.incrementalize)
                        .append(System.lineSeparator());
            if (this.ignoreOrderBy != other.ignoreOrderBy)
                result.append(", ignoreOrderBy=")
                        .append(this.ignoreOrderBy)
                        .append("!=")
                        .append(other.ignoreOrderBy)
                        .append(System.lineSeparator());
            if (this.outputsAreSets != other.outputsAreSets)
                result.append(", outputsAreSets=")
                        .append(this.outputsAreSets)
                        .append("!=")
                        .append(other.outputsAreSets)
                        .append(System.lineSeparator());
            if (this.unaryPlusNoop != other.unaryPlusNoop)
                result.append(", unaryPlusNoop=")
                        .append(this.unaryPlusNoop)
                        .append("!=")
                        .append(other.unaryPlusNoop)
                        .append(System.lineSeparator());
            result.append("}")
                    .append(System.lineSeparator());
            return result.toString();
        }
    }

    public String canonicalName(ProgramIdentifier name) {
        return this.canonicalName(name.name(), name.isQuoted());
    }

    public String canonicalName(String name, boolean nameIsQuoted) {
        if (nameIsQuoted)
            return name;
        Casing casing = Casing.TO_LOWER;
        return SqlParserUtil.toCase(name, casing);
    }

    @Override
    public String diff(CompilerOptions other) {
        return this.languageOptions.diff(other.languageOptions) +
                this.ioOptions.diff(other.ioOptions);
    }

    /** Options related to input and output. */
    @SuppressWarnings("CanBeFinal")
    public static class IO implements IDiff<IO>, IValidate {
        @Parameter(names = "--anonymize", description = "Produce in the output file an anonymized version of the input program")
        public boolean anonymize = false;
        @Parameter(names = "--format",
                description = "Output the SQL program reformatted")
        public boolean format = false;
        @DynamicParameter(names = "-T",
                description = "Specify logging level for a class (can be repeated)")
        public Map<String, String> loggingLevel = new HashMap<>();
        @Parameter(names = "--noRust", description = "Do not generate Rust output files")
        public boolean noRust = false;
        @Parameter(names = "--enterprise", description = "Generate code supporting enterprise features")
        public boolean enterprise = false;
        @Parameter(names="-o", description = "Output file; stdout if not specified")
        public String outputFile = "";
        @Parameter(names="--errors", description = "Error output file; stderr if not specified")
        public String errorFile = "";
        @Parameter(names = {"--jpg", "-jpg"}, description = "Emit a jpg image of the circuit instead of Rust")
        public boolean emitJpeg = false;
        @Parameter(names = {"--png", "-png"}, description = "Emit a png image of the circuit instead of Rust")
        public boolean emitPng = false;
        @Parameter(names = {"--svg", "-svg"}, description = "Emit an svg image of the circuit instead of Rust")
        public boolean emitSvg = false;
        @Parameter(names="--jit", description = "Emit a JSON representation suitable for an interpreter")
        public boolean interpreterJson = false;
        @Parameter(names="--gen2", description = "Compile for the Gen-2 engine: emit the circuit IR (as --jit does) and drop the primary-key columns from the value of an indexed source")
        public boolean gen2 = false;
        @Nullable @Parameter(names = "--plan", description = "Emit the Calcite plan of the program in the specified JSON file")
        public String emitPlan = null;
        @Nullable @Parameter(names = "--dataflow", description = "Emit the Dataflow graph of the program in the specified JSON file")
        public String emitDataflow = null;
        @Parameter(names = {"--je", "-je"}, description = "Emit error messages as a JSON array to the error output")
        public boolean emitJsonErrors = false;
        @Parameter(names = {"--js", "-js"},
                description = "Emit a JSON file containing the schema of all views and tables in the specified file.")
        @Nullable
        public String emitJsonSchema = null;
        @Parameter(names = "-q", description = "Quiet: do not print warnings")
        public boolean quiet = false;
        @Parameter(description = "Input file to compile", required = true)
        @Nullable
        public String inputFile = null;
        @Parameter(names = "-v", description = "Output verbosity")
        public int verbosity = 0;
        @Parameter(names = "--handles",
                description = "Use handles (true) or Catalog (false) in the emitted Rust code")
        public boolean emitHandles = false;
        @Parameter(names = "--trimInputs", description = "Do not ingest unused fields of input tables")
        public boolean trimInputs = false;
        @Parameter(names = "--crates", description = "Followed by a program name. Generates code using multiple crates; " +
                "`outputFile` is interpreted as a directory.")
        public String crates = "";
        @Parameter(names = "--runtime", description = "Followed by a path.  Path to the runtime to use.  " +
                "Used in conjunction with '--crates'.")
        public String runtimePath = "";
        @Parameter(names = "--correlatedColumns",
                description = "Dump information about the columns that are used in join equality comparisons")
        public boolean correlatedColumns = false;

        // Hidden options used for testing
        @Parameter(names = "--sqlnames", hidden = true,
                description = "Use the table names as identifiers in the generated code")
        public boolean sqlNames = false;
        @Parameter(names = "--raw", hidden = true,
                description = "Do not generate any internal tables (ERROR, NOW, etc).")
        public boolean raw = false;
        @Parameter(hidden = true, names = "--input_circuit",
                description = "Do not process the circuit, return immediately after creation.  Used for testing")
        public boolean inputCircuit = false;
        @Parameter(hidden = true, names = "--skip_calcite_optimization",
                description = "Calcite optimizer steps whose names match this regex are not applied.  Used for testing")
        public String skipCalciteOptimizations = "";
        @Parameter(hidden = true, names = "--testing",
                description = "Signals that compiler is invoked from a testing path: disables some warnings")
        public boolean testing = false;
        /** Testing only: serialize the circuit to JSON and decode it back after every
         * optimization pass.  SerializationTests sets this; the other tests do not. */
        public boolean checkSerialization = false;

        @Parameter(hidden = true, names = "--dump-circuits",
                description = "Directory for versioned S2, S3, and S4 test observations")
        public String dumpCircuits = "";
        @Parameter(hidden = true, names = "--dump-producer-commit",
                description = "Source revision of the compiler producing test observations")
        public String dumpProducerCommit = "";
        @Parameter(hidden = true, names = "--dump-runtime-abi",
                description = "Runtime ABI/build identity for test observations")
        public String dumpRuntimeAbi = "";

        @Parameter(hidden = true, names = "--write-s2",
                description = "Write an experimental S2 replay file; requires --input_circuit")
        public String writeS2 = "";
        @Parameter(hidden = true, names = "--read-s2",
                description = "Read the input as an experimental S2 replay file")
        public boolean readS2 = false;
        @Parameter(hidden = true, names = "--write-s3",
                description = "Write an experimental optimized-circuit replay file")
        public String writeS3 = "";
        @Parameter(hidden = true, names = "--read-s3",
                description = "Read an optimized circuit and run the Java tail")
        public boolean readS3 = false;

        @Parameter(hidden = true, names = "--rust-optimizer-passes",
                description = "Run the supported circuit optimizations in the Rust library")
        public boolean rustOptimizerPasses = false;

        @com.fasterxml.jackson.annotation.JsonIgnore
        @Parameter(names = "--rust-frontend",
                description = "Bind and lower SQL in Rust within this compiler process")
        public boolean rustFrontend = false;

        // Used only for internal testing
        public boolean nowStream = true;
        @Parameter(names = "--version", description = "Print compiler version", help = true)
        public boolean showVersion = false;

        /** Only compare fields that matter. */
        public boolean same(IO other) {
            return this.emitHandles == other.emitHandles &&
                    this.trimInputs == other.trimInputs;
        }

        public boolean multiCrates() {
            return !this.crates.isEmpty();
        }

        /** Whether to emit the circuit IR instead of Rust.  {@code --jit} asks for the IR
         * alone; {@code --gen2} implies it, and additionally changes how the IR is built
         * (see {@link #gen2}). */
        public boolean emitCircuitIr() {
            return this.interpreterJson || this.gen2;
        }

        @Override
        public boolean validate(IErrorReporter reporter) {
            int count = 0;
            int seamFlags = (this.writeS2.isEmpty() ? 0 : 1) + (this.writeS3.isEmpty() ? 0 : 1)
                    + (this.readS2 ? 1 : 0) + (this.readS3 ? 1 : 0);
            boolean optimizeCheckpoint = seamFlags == 2 && this.readS2 && !this.writeS3.isEmpty();
            if (this.rustFrontend && (this.readS2 || this.readS3 || this.inputCircuit
                    || this.anonymize || this.format)) {
                reporter.reportError(SourcePositionRange.INVALID, "Invalid options",
                        "--rust-frontend requires SQL input and optimized circuit output");
                return false;
            }
            if ((seamFlags > 1 && !optimizeCheckpoint) || (!this.writeS2.isEmpty() && !this.inputCircuit)
                    || ((this.readS2 || this.readS3 || !this.writeS3.isEmpty()) && this.inputCircuit)) {
                reporter.reportError(SourcePositionRange.INVALID, "Invalid options",
                        "Choose one circuit seam flag or --read-s2 with --write-s3. Only --write-s2 takes --input_circuit");
                return false;
            }
            if ((seamFlags > 0 || this.rustFrontend)
                    && (this.dumpProducerCommit.isBlank() || this.dumpRuntimeAbi.isBlank())) {
                reporter.reportError(SourcePositionRange.INVALID, "Invalid options",
                        "Circuit replay requires --dump-producer-commit and --dump-runtime-abi");
                return false;
            }
            if (!this.dumpCircuits.isEmpty() &&
                    (this.dumpProducerCommit.isBlank() || this.dumpRuntimeAbi.isBlank())) {
                reporter.reportError(SourcePositionRange.INVALID, "Invalid options",
                        "--dump-circuits requires --dump-producer-commit and --dump-runtime-abi");
                return false;
            }
            if (this.emitJpeg)
                count++;
            if (this.emitSvg)
                count++;
            if (this.emitPng)
                count++;
            if (count > 1) {
                reporter.reportError(SourcePositionRange.INVALID, "Invalid options",
                        "Options -png/-jpg/-svg cannot be used at the same time");
                return false;
            }
            return true;
        }

        @Override
        public String toString() {
            return "IO{" +
                    "\n\tanonymize=" + this.anonymize +
                    ",\n\tcorrelatedColumns=" + this.correlatedColumns +
                    ",\n\tcrates=" + this.crates +
                    ",\n\temitHandles=" + this.emitHandles +
                    ",\n\temitJpeg=" + this.emitJpeg +
                    ",\n\temitSvg=" + this.emitSvg +
                    ",\n\tinterpreterJson=" + this.interpreterJson +
                    ",\n\tgen2=" + this.gen2 +
                    ",\n\temitJsonErrors=" + this.emitJsonErrors +
                    ",\n\temitJsonSchema=" + Utilities.singleQuote(this.emitJsonSchema) +
                    ",\n\temitPlan=" + this.emitPlan +
                    ",\n\temitPng=" + this.emitPng +
                    ",\n\terrorFile=" + Utilities.singleQuote(this.errorFile) +
                    ",\n\tinputFile=" + Utilities.singleQuote(this.inputFile) +
                    ",\n\tnoRust=" + this.noRust +
                    ",\n\toutputFile=" + Utilities.singleQuote(this.outputFile) +
                    ",\n\tquiet=" + this.quiet +
                    ",\n\tformat=" + this.format +
                    ",\n\truntime=" + Utilities.singleQuote(this.runtimePath) +
                    ",\n\ttrimInputs=" + this.trimInputs +
                    ",\n\tverbosity=" + this.verbosity +
                    '}';
        }

        @Override
        public String diff(IO other) {
            if (this.same(other))
                return "";
            return "IO{" +
                    (this.emitHandles != other.emitHandles ? ".emitHandles=" +
                            this.emitHandles + "!=" + other.emitHandles: "")
                    + (this.trimInputs != other.trimInputs ? ".trimInputs=" +
                            this.trimInputs + "!=" + other.trimInputs: "") +
                    "}";
        }
    }

    @Parameter(names = {"-h", "--help", "-?"}, help=true, description = "Show this message and exit")
    public boolean help;
    @ParametersDelegate
    public IO ioOptions = new IO();
    @ParametersDelegate
    public Language languageOptions = new Language();

    public boolean same(CompilerOptions other) {
        if (!this.ioOptions.same(other.ioOptions)) return false;
        return this.languageOptions.same(other.languageOptions);
    }

    @Override
    public int hashCode() {
        int result = (this.help ? 1 : 0);
        result = 31 * result + this.ioOptions.hashCode();
        result = 31 * result + this.languageOptions.hashCode();
        return result;
    }

    @Override
    public String toString() {
        return "CompilerOptions{" +
                "\nhelp=" + this.help +
                ",\nioOptions=" + this.ioOptions +
                ",\noptimizerOptions=" + this.languageOptions +
                "\n}";
    }

    public CompilerOptions() {}

    public static CompilerOptions getDefault() {
        return new CompilerOptions();
    }

    public boolean generateMultiCrateMain() {
        return this.ioOptions.multiCrates() &&
                !this.ioOptions.runtimePath.isEmpty();
    }

    @Override
    public boolean validate(IErrorReporter reporter) {
        return this.ioOptions.validate(reporter) &&
                this.languageOptions.validate(reporter);
    }
}
