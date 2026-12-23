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
 *
 *
 */

package org.dbsp.util;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonLocation;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.util.DefaultIndenter;
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.util.TimeString;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.errors.SourcePosition;
import org.dbsp.sqlCompiler.compiler.errors.SourcePositionRange;
import org.jetbrains.annotations.Contract;

import javax.annotation.Nullable;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

public class Utilities {
    private Utilities() {}

    public static String getCurrentStackTrace() {
        StackTraceElement[] stackTrace = Thread.currentThread().getStackTrace();
        StringBuilder stackTraceBuilder = new StringBuilder();
        for (int i = 3; i < stackTrace.length; i++) {
            stackTraceBuilder.append(stackTrace[i].toString()).append("\n");
        }
        return stackTraceBuilder.toString();
    }

    public static byte[] extractFileFromZip(String zipPath, String targetFileName) throws IOException {
        try (ZipInputStream zis = new ZipInputStream(new FileInputStream(zipPath))) {
            ZipEntry entry;
            while ((entry = zis.getNextEntry()) != null) {
                if (entry.getName().equals(targetFileName)) {
                    ByteArrayOutputStream baos = new ByteArrayOutputStream();
                    byte[] buffer = new byte[4096];
                    int len;
                    while ((len = zis.read(buffer)) > 0) {
                        baos.write(buffer, 0, len);
                    }
                    return baos.toByteArray();
                }
            }
        }
        throw new RuntimeException("Could not find file " + targetFileName + " in zip archive");
    }

    /** A custom version of assert.  We would like to use assert,
     * but it is compiled out in release.
     * @param expression  When this expression is false, this function throws. */
    @Contract("false -> fail")
    public static void enforce(boolean expression) {
        if (!expression) {
            throw new InternalCompilerError(
                    "Assertion failed" + System.lineSeparator() + getCurrentStackTrace());
        }
    }

    /** A custom version of assert.  We would like to use assert,
     * but it is compiled out in release.
     * @param expression  When this expression is false, this function throws.
     * @param message     Message for exception when expression is false */
    @Contract("false, _ -> fail")
    public static void enforce(boolean expression, Supplier<String> message) {
        if (!expression)
            throw new InternalCompilerError(message.get() + System.lineSeparator() + getCurrentStackTrace());
    }

    /** Signal that a code path must not be reached.
     * @param message  Explanation included in the exception */
    @Contract("_ -> fail")
    public static void fail(String message) {
        throw new InternalCompilerError(message + System.lineSeparator() + getCurrentStackTrace());
    }

    /** Delete a file/directory recursively
     *
     * @param file File to delete.
     * @param self If true, delete the file too, otherwise delete only children.
     */
    public static void deleteRecursive(File file, boolean self) {
        if (!file.exists())
            return;
        if (file.isDirectory()) {
            File[] files = file.listFiles();
            if (files == null)
                return;
            for (File f : files)
                deleteRecursive(f, true);
        }
        if (self) {
            Utilities.deleteFile(file, true);
        }
    }

    /** Delete recursively the contents of a directory. */
    public static void deleteContents(File file) {
        deleteRecursive(file, false);
    }

    public static void deleteFile(@Nullable File file, boolean enforce) {
        if (file == null)
            return;
        if (!file.exists())
            return;
        boolean success = file.delete();
        if (enforce)
            Utilities.enforce(success, () -> "Could not delete file " + file.getName());
    }

    public static String getBaseName(String filePath) {
        File file = new File(filePath);
        String fileName = file.getName();
        int dotIndex = fileName.lastIndexOf('.');
        return (dotIndex == -1) ? fileName : fileName.substring(0, dotIndex);
    }

    /** Escape special characters in a string.
     * @param unicodeBraces If true write each Unicode character as one Rust \\u{} escape,
     *                      otherwise write each UTF-16 code unit as one JSON \\u escape */
    public static String escape(String value, boolean unicodeBraces) {
        StringBuilder builder = new StringBuilder();
        final int length = value.length();
        for (int offset = 0; offset < length; ) {
            final int c = value.codePointAt(offset);
            //if (c == '\'') builder.append("\\'");
            // else
            if (c == '\\') builder.append("\\\\");
            else if (c == '\"' ) builder.append("\\\"");
            else if (c == '\r' ) builder.append("\\r");
            else if (c == '\n' ) builder.append("\\n");
            else if (c == '\t' ) builder.append("\\t");
            else if (c < 32 || c >= 127) {
                if (unicodeBraces) {
                    builder.append(String.format("\\u{%04x}", c));
                } else {
                    // JSON writes a character above U+FFFF as a surrogate pair
                    for (char unit: Character.toChars(c))
                        builder.append(String.format("\\u%04x", (int) unit));
                }
            } else
                builder.append((char)c);
            offset += Character.charCount(c);
        }
        return builder.toString();
    }

    /** Detects if the dot executable (from graphviz) is installed. */
    public static boolean isDotInstalled() {
        try {
            runProcess(".", "dot", "-V");
            return true;
        } catch (Exception unused) {
            return false;
        }
    }

    public static ObjectMapper deterministicObjectMapper() {
        return JsonMapper
                .builder()
                .configure(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY, true)
                .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true)
                .configure(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY, true)
                .build();
    }

    /**
     * If {@code value} is valid JSON, returns it pretty-printed using {@code indent}
     * spaces per indentation level.
     * Returns the original string unchanged when the value is not valid JSON.
     */
    public static String tryFormatAsJson(String value, int indent) {
        try {
            Object parsed = deterministicObjectMapper().readValue(value, Object.class);
            DefaultPrettyPrinter printer = new DefaultPrettyPrinter();
            // Arrays use NopIndenter so "[" and "{" appear on the same line as the key.
            printer.indentArraysWith(DefaultPrettyPrinter.NopIndenter.instance);
            printer.indentObjectsWith(new DefaultIndenter(" ".repeat(indent), "\n"));
            return deterministicObjectMapper().writer(printer).writeValueAsString(parsed);
        } catch (Exception e) {
            return value;
        }
    }

    /** Add double quotes around string and escape symbols that need it.
     * @param unicodeBraces If true use \\u{} for Unicode, otherwise use \\u. */
    public static String doubleQuote(String value, boolean unicodeBraces) {
         return "\"" + escape(value, unicodeBraces) + "\"";
    }

    /** Rust raw string literal for value.  The # delimiter is longer than every
     * run of # that follows a quote in value, so value cannot end the literal.
     * Returns an escaped literal when a raw string cannot hold value. */
    public static String rustRawString(String value) {
        // Rust allows at most 255 # and no bare CR in a raw string
        final int maxHashes = 255;
        String hashes = "#";
        while (hashes.length() <= maxHashes && value.contains("\"" + hashes))
            hashes += "#";
        if (hashes.length() > maxHashes || value.indexOf('\r') >= 0)
            return doubleQuote(value, true);
        return "r" + hashes + "\"" + value + "\"" + hashes;
    }

    /** Jackson quotes a bad token in full, and the token can be an inline credential */
    static String withoutRejectedToken(String message) {
        final String prefix = "Unrecognized token '";
        final String suffix = "': was expecting";
        int end = message.lastIndexOf(suffix);
        if (!message.startsWith(prefix) || end < prefix.length())
            return message;
        return "Unrecognized token: was expecting" + message.substring(end + suffix.length());
    }

    /** Parse and validate a JSON text string, returning either the parsed object or an error to show to the user */
    public static Result<JsonNode> validateJson(String body) {
        try {
            JsonNode node = Utilities.deterministicObjectMapper().readTree(body);
            return Result.ok(node);
        } catch (JsonMappingException e) {
            throw new RuntimeException(e);
        } catch (JsonProcessingException e) {
            JsonLocation location = e.getLocation();
            if (location != null) {
                String[] lines = body.split("\\r?\\n");
                int errorLineIdx = location.getLineNr() - 1; // getLineNr() is 1-based
                if (errorLineIdx < 0 || errorLineIdx >= lines.length) {
                    // Check if the position is within the document.
                    return Result.err(new ErrorWithPosition(withoutRejectedToken(e.getMessage()), SourcePositionRange.INVALID));
                }

                SourcePosition pos = new SourcePosition(location);
                return Result.err(new ErrorWithPosition(withoutRejectedToken(e.getOriginalMessage()), pos.asRange()));
            } else {
                return Result.err(new ErrorWithPosition(withoutRejectedToken(e.getMessage()), SourcePositionRange.INVALID));
            }
        }
    }

    /**
     * Given a Json document as a text string, find the position of a specific JSON element
     * specified using a JSON pointer.
     *
     * @param json          The raw JSON source string to scan.
     * @param targetPointer A standard JSON Pointer string (e.g., "/users/0/email")
     *                      representing the path to the element.
     * @param toValue       If true, advance the pointer to the value associated with the key found.
     * @return A {@link JsonLocation} containing the line and column number of the
     * start of the target token, or {@code null} if the path is not found or the document is invalid.
     * @see <a href="https://datatracker.ietf.org/doc/html/rfc6901">RFC 6901 (JSON Pointer)</a>
     */
    @Nullable
    public static SourcePosition jsonPointerLocation(String json, String targetPointer, boolean toValue) {
        // Unfortunately the Jackson library does not keep track of source positions after parsing JSON,
        // so we need to reparse it to find out where something is when we need to provide good error messages.
        JsonFactory factory = new JsonFactory();
        try (JsonParser parser = factory.createParser(json)) {
            while (parser.nextToken() != null) {
                String currentPath = parser.getParsingContext().pathAsPointer().toString();
                if (currentPath.equals(targetPointer)) {
                    if (toValue) {
                        parser.nextToken();
                    }
                    return new SourcePosition(parser.currentTokenLocation());
                }
            }
        } catch (IOException e) {
            return null;
        }
        return null;
    }

    /** The range of the JSON value at a pointer, from its first to its last character.
     * For a scalar value the range has only the first character.
     * Returns null if the pointer is not found or the JSON is not valid. */
    @Nullable
    public static SourcePositionRange jsonPointerRange(String json, String targetPointer) {
        JsonFactory factory = new JsonFactory();
        try (JsonParser parser = factory.createParser(json)) {
            while (parser.nextToken() != null) {
                String currentPath = parser.getParsingContext().pathAsPointer().toString();
                // The name of an object member has the same pointer as its value.
                JsonToken token = parser.currentToken();
                if (!currentPath.equals(targetPointer) || token.isStructEnd() || token == JsonToken.FIELD_NAME)
                    continue;
                SourcePosition start = new SourcePosition(parser.currentTokenLocation());
                // Moves to the matching end token. Does nothing for a scalar.
                parser.skipChildren();
                SourcePosition end = new SourcePosition(parser.currentTokenLocation());
                return new SourcePositionRange(start, end);
            }
        } catch (IOException e) {
            return null;
        }
        return null;
    }

    /** Just adds single quotes around a string.  No escaping is performed. */
    public static String singleQuote(@Nullable String other) {
         return "'" + other + "'";
     }

    /**
     * put something in a hashmap that is supposed to be new.
     * @param map    Map to insert in.
     * @param key    Key to insert in map.
     * @param value  Value to insert in map.
     * @return       The inserted value.
     */
    @SuppressWarnings("UnusedReturnValue")
    public static <K, V, VE extends V> VE putNew(Map<K, V> map, K key, VE value) {
        V previous = map.put(Objects.requireNonNull(key), Objects.requireNonNull(value));
        if (previous != null)
            throw new RuntimeException("Key " + key + " already mapped to " + previous + " when adding " + value);
        return value;
    }

    /** Print a ResultSet obtained from some database. */
    @SuppressWarnings("unused")
    public static void showResultSet(ResultSet result, PrintStream out) throws SQLException {
        int columnCount = result.getMetaData().getColumnCount();
        while (result.next()) {
            for (int i = 1; i <= columnCount; i++) {
                if (i > 1)
                    out.print(", ");
                out.print(result.getString(i));
            }
            out.println();
        }
    }

    public static String readFile(String filename) throws IOException {
        return readFile(Paths.get(filename));
    }

    public static String readFile(Path filename) throws IOException {
        Utilities.enforce(!filename.toFile().isDirectory(), () -> filename + " is a directory");
        List<String> lines = Files.readAllLines(filename);
        return String.join(System.lineSeparator(), lines);
    }

    public static void writeFile(Path filename, String contents) throws IOException {
        try (FileWriter writer = new FileWriter(filename.toFile())) {
            writer.write(contents);
        }
    }

    /**
     * Get a value that must exist in a map.
     * @param map  Map to look for.
     * @param key  Key the value is indexed with.
     */
    public static <K, V> V getExists(Map<K, V> map, K key) {
        V result = map.get(key);
        if (result == null)
            throw new RuntimeException("Key '" + key + "' does not exist in map");
        return result;
    }

    /** True when a simple identifier is quoted. */
    public static boolean identifierIsQuoted(SqlIdentifier id) {
        // Heuristic: the name is quoted if it's shorter than the position would indicate.
        SqlParserPos parserPosition = id.getParserPosition();
        int posLen = parserPosition.getEndColumnNum() - parserPosition.getColumnNum();
        int len = id.getSimple().length();
        return posLen > len;
    }

    /**
     * Remove a value that must exist in a map.
     * @param map  Map to look for.
     * @param key  Key the value is indexed with.
     */
    @SuppressWarnings({"unused", "UnusedReturnValue"})
    public static <K, V> V removeExists(Map<K, V> map, K key) {
        V result = map.remove(key);
        if (result == null)
            throw new RuntimeException("Key " + key + " does not exist in map");
        return result;
    }

    public static <T> T removeLast(List<T> data) {
        if (data.isEmpty())
            throw new RuntimeException("Removing from empty list");
        return data.remove(data.size() - 1);
    }

    public static <T> void removeLast(List<T> data, T expected) {
        T removed = removeLast(data);
        Utilities.enforce(removed.equals(expected),
                () -> "Unexpected node popped " + removed + " expected " + expected);
    }

    public static <T> T[] arraySlice(T[] data, int start, int endExclusive) {
        if (endExclusive > data.length)
            throw new RuntimeException("Slice larger than array " + endExclusive + " vs " + data.length);
        return Arrays.copyOfRange(data, start, endExclusive);
    }

    public static <T> T[] arraySlice(T[] data, int start) {
        return Utilities.arraySlice(data, start, data.length);
    }

    /**
     * Run a process.
     * @param directory    Working directory for process.
     * @param environment  A map of values for environment variables.
     * @param commands     Command and arguments to execute.
     */
    public static void runProcess(String directory, Map<String, String> environment, String[] commands)
            throws IOException, InterruptedException {
        File out = File.createTempFile("out", ".tmp", new File("."));
        out.deleteOnExit();
        ProcessBuilder processBuilder = new ProcessBuilder()
                .command(commands)
                .directory(new File(directory))
                // If this is called from a JUNIT test the output
                // of the process interferes with the surefire plugin communication,
                // so we need to redirect the output.
                .redirectOutput(out)
                .redirectError(out);
        Map<String, String> env = processBuilder.environment();
        env.putAll(environment);
        Process process = processBuilder.start();
        int exitCode = process.waitFor();
        if (exitCode != 0) {
            // Only print process output if an error occurred.
            List<String> strings = Files.readAllLines(out.toPath());
            for (String s: strings)
                System.out.println(s);
        }
        if (exitCode != 0) {
            throw new RuntimeException("Process failed with exit code " + exitCode);
        }
    }

    public static void createEmptyFile(Path path) {
        try {
            File parent = path.getParent().toFile();
            if (!parent.exists()) {
                Files.createDirectories(path.getParent());
            }
            PrintStream outputStream = new PrintStream(Files.newOutputStream(path));
            outputStream.println();
            outputStream.close();
        } catch (IOException e) {
            throw new RuntimeException("Cannot create file " + path + ": " + e.getMessage());
        }
    }

    public static void runProcess(String directory, String... commands) throws IOException, InterruptedException {
        runProcess(directory, new HashMap<>(), commands);
    }

    /** Number of cargo jobs to use when testing locally */
    static final int LOCAL_CARGO_JOBS = 8;

    static final HashMap<String, String> STACK = new HashMap<>() {{ put("RUST_MIN_STACK", "8388608"); }};

    static void compileAndTest(String directory, boolean quiet, String... extraArgs) throws IOException, InterruptedException {
        List<String> args = new ArrayList<>();
        args.add("cargo");
        args.add("test");
        if (!Utilities.inCI()) {
            args.add("--jobs");
            args.add(Integer.toString(LOCAL_CARGO_JOBS));
        }
        args.addAll(Arrays.asList(extraArgs));
        if (quiet) {
            args.add("-q");
        } else {
            args.add("--");
            args.add("--show-output");
        }
        runProcess(directory, STACK, args.toArray(new String[0]));
    }

    static void addExtraArgs(List<String> args, String... packages) {
        for (String pack: packages) {
            if (pack.isEmpty())
                continue;
            args.add("--package");
            args.add(pack);
        }
    }

    static final boolean retry = false;
    /** Compile the rust code generated and run it using 'cargo test' */
    public static void compileAndTestRust(String directory, boolean quiet, String... extraArgs)
            throws IOException, InterruptedException {
        try {
           compileAndTest(directory, quiet, extraArgs);
        } catch (RuntimeException ex) {
            if (!retry)
                throw ex;
            // Sometimes the rust compiler crashes; retry.
            runProcess(directory, "cargo", "clean");
            compileAndTest(directory, quiet, extraArgs);
        }
    }

    /** Compile the rust code generated and check it using 'cargo check' */
    public static void compileAndCheckRust(String directory, boolean quiet)
            throws IOException, InterruptedException {
        compileAndCheckRust(directory, quiet, "");
    }

    /** Compile the rust code generated and check it using 'cargo check'.
     * @param features Comma-separated cargo features to enable; empty for none. */
    public static void compileAndCheckRust(
            String directory, boolean quiet, String features, String... packages)
            throws IOException, InterruptedException {
        List<String> args = new ArrayList<>();
        args.add("cargo");
        args.add("check");
        if (!Utilities.inCI()) {
            args.add("--jobs");
            args.add(Integer.toString(LOCAL_CARGO_JOBS));
        }
        if (quiet)
            args.add("--quiet");
        if (!features.isEmpty()) {
            args.add("--features");
            args.add(features);
        }
        addExtraArgs(args, packages);
        // 'cargo check' and 'cargo test' carry different per-profile fingerprints.
        // Sharing one target dir makes every switch between a checking test and a
        // running test re-dirty the dependency graph, so the build never settles.
        // Give check its own target dir to keep the two profiles from colliding.
        File checkTarget = new File(new File(directory).getCanonicalFile().getParentFile(), "target-check");
        Map<String, String> env = new HashMap<>();
        env.put("CARGO_TARGET_DIR", checkTarget.getPath());
        runProcess(directory, env, args.toArray(new String[0]));
    }

    public static <T> T last(List<T> data) {
        if (data.isEmpty())
            throw new RuntimeException("Extracting last element from empty list");
        return data.get(data.size() - 1);
    }

    /** Strict and reserved Rust keywords of editions 2021 and 2024, and '_'. */
    private static final Set<String> RUST_RESERVED = Set.of(
            "as", "break", "const", "continue", "crate", "else", "enum", "extern", "false", "fn",
            "for", "if", "impl", "in", "let", "loop", "match", "mod", "move", "mut", "pub", "ref",
            "return", "self", "Self", "static", "struct", "super", "trait", "true", "type", "unsafe",
            "use", "where", "while", "async", "await", "dyn", "abstract", "become", "box", "do",
            "final", "macro", "override", "priv", "typeof", "unsized", "virtual", "yield", "try",
            "gen", "_");

    /** True if Rust does not accept the identifier as a name. */
    public static boolean isRustReserved(String identifier) {
        return RUST_RESERVED.contains(identifier);
    }

    public static boolean isLegalRustIdentifier(String identifier) {
        if (identifier.isEmpty() || isRustReserved(identifier))
            return false;
        boolean first = true;
        final int length = identifier.length();
        for (int offset = 0; offset < length; ) {
            int codepoint = identifier.codePointAt(offset);
            if (first) {
                if (!Character.isLetter(codepoint) && codepoint != '_')
                    return false;
            } else if (!Character.isLetterOrDigit(codepoint) && codepoint != '_') {
                return false;
            }
            first = false;
            offset += Character.charCount(codepoint);
        }
        return true;
    }

    public static <T> List<T> concat(List<T> left, List<T> right) {
        List<T> result = new ArrayList<>(left);
        result.addAll(right);
        return result;
    }

    public static long timeStringToNanoseconds(TimeString ts) {
        // TimeString has a pretty strict format
        String v = ts.toString();
        long time = Integer.parseInt(v.substring(0, 2));
        int m = Integer.parseInt(v.substring(3, 5));
        time = time * 60 + m;
        int s = Integer.parseInt(v.substring(6, 8));
        time = time * 60 + s;
        long ns = 0;
        if (v.length() > 9) {
            String tail = v.substring(9);
            tail = tail + "000000000";
            tail = tail.substring(0, 9);
            ns = Long.parseLong(tail);
        }
        time = time * 1_000_000_000 + ns;
        return time;
    }

    static void toDepth(JsonNode node, int depth, IIndentStream stream) {
        if (depth < 0) {
            stream.append("...").newline();
            return;
        }
        if (node.isObject()) {
            stream.append("{").increase();
            Iterator<String> it = node.fieldNames();
            while (it.hasNext()) {
                String field = it.next();
                stream.appendJsonLabelAndColon(field);
                toDepth(node.get(field), depth - 1, stream);
            }
            stream.decrease().append("}").newline();
        } else if (node.isArray()) {
            stream.append("[").increase();
            node.forEach(element -> toDepth(element, depth - 1, stream));
            stream.decrease().append("]").newline();
        } else {
            stream.append(node.asText()).newline();
        }
    }

    /** Serialize as String an object to the specified depth */
    public static String toDepth(JsonNode node, int depth) {
        IndentStreamBuilder builder = new IndentStreamBuilder();
        toDepth(node, depth, builder);
        return builder.toString();
    }

    public static JsonNode getProperty(JsonNode node, String property) {
        JsonNode prop = node.get(property);
        Utilities.enforce(prop != null,
                () -> "Node does not have property " + Utilities.singleQuote(property) +
                Utilities.toDepth(node, 1));
        return prop;
    }

    /** True if {@code node} is present and is not the JSON {@code null}. */
    public static boolean isNotNull(@Nullable JsonNode node) {
        return node != null && !node.isNull();
    }

    /**
     * True if both fields appear in a parsed document, even with a JSON {@code null}
     * value.  Jackson reads an explicit {@code null} as a {@code NullNode} and leaves an
     * absent field {@code null}, so the two are told apart.
     */
    public static boolean bothNonNull(@Nullable JsonNode first, @Nullable JsonNode second) {
        return first != null && second != null;
    }

    public static boolean getBooleanProperty(JsonNode node, String property) {
        JsonNode prop = Utilities.getProperty(node, property);
        return prop.asBoolean();
    }

    public static String getStringProperty(JsonNode node, String property) {
        JsonNode prop = Utilities.getProperty(node, property);
        return prop.asText();
    }

    public static int getIntProperty(JsonNode node, String property) {
        JsonNode prop = Utilities.getProperty(node, property);
        return prop.asInt();
    }

    public static long getLongProperty(JsonNode node, String property) {
        JsonNode prop = Utilities.getProperty(node, property);
        return prop.asLong();
    }

    public static <T> Set<T> concatSet(Set<T> left, Set<T> right) {
        Set<T> result = new HashSet<>(left);
        result.addAll(right);
        return result;
    }

    static List<String> appendToEach(List<String> list, String suffix) {
        if (suffix.isEmpty())
            return list;
        List<String> result = new ArrayList<>();
        for (String l: list) {
            result.add(l + suffix);
        }
        return result;
    }

    /** Given a filename pattern which contains braces (but not ? or *), expand it into multiple filenames */
    public static List<String> expandBraces(String pattern) {
        List<String> expansion = new ArrayList<>();
        expansion.add("");
        while (true) {
            int open = pattern.indexOf("{");
            if (open < 0)
                return appendToEach(expansion, pattern);
            String prefix = pattern.substring(0, open);
            String tail = pattern.substring(open + 1);
            int close = tail.indexOf("}");
            if (close < 0)
                throw new RuntimeException("{} missing close brace");
            String choices = tail.substring(0, close);
            String[] split = choices.split(",");
            List<String> next = new ArrayList<>();
            for (String s: split) {
                next.addAll(appendToEach(expansion, prefix + s));
            }
            expansion = next;
            pattern = tail.substring(close + 1);
        }
    }

    /** True if the CI environment variable is set */
    public static boolean inCI() {
        return System.getenv("CI") != null;
    }

    /** Convert str to title case: capital followed by lowercase */
    public static String titleCase(String str) {
        if (str.isEmpty())
            return str;
        return str.substring(0, 1).toUpperCase(Locale.ENGLISH) +
                str.substring(1).toLowerCase(Locale.ENGLISH);
    }

    /** Return the number of times 'pattern' occurs in 'string' (non-overlapping matches) */
    public static int countMatches(String string, String pattern) {
        return string.split(Pattern.quote(pattern), -1).length - 1;
    }

    /** The number of digits after the last period in {@code value}, or 0 if the characters
     * after the period are not all digits. */
    public static int fractionalDigits(String value) {
        int period = value.lastIndexOf('.');
        if (period < 0)
            return 0;
        String fraction = value.substring(period + 1);
        if (fraction.isEmpty() || !fraction.chars().allMatch(Character::isDigit))
            return 0;
        return fraction.length();
    }

    /** True if the TIME or TIMESTAMP string {@code value} has a fraction of a second that is not zero */
    public static boolean hasFraction(String value) {
        int period = value.indexOf('.');
        return period >= 0 && value.substring(period + 1).chars().anyMatch(c -> c != '0');
    }
}
