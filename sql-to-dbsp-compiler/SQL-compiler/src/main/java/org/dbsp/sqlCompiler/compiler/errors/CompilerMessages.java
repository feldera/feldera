package org.dbsp.sqlCompiler.compiler.errors;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.runtime.CalciteException;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.IHasSourcePositionRange;
import org.dbsp.util.Utilities;

import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public class CompilerMessages {
    /** The message of a parse exception without its position, which the error reports separately */
    static String messageWithoutPosition(SqlParseException e) {
        String message = Objects.requireNonNullElse(e.getMessage(), "");
        SqlParserPos pos = e.getPos();
        if (pos == null)
            // Calcite reports no position when the parser fails with an Error
            return message;
        String position = " at line " + pos.getLineNum() + ", column " + pos.getColumnNum();
        int index = message.indexOf(position);
        if (index < 0)
            return message;
        return message.substring(0, index) + message.substring(index + position.length());
    }

    static final String STACK_OVERFLOW = "Stack overflow";
    static final String STACK_OVERFLOW_MESSAGE =
            "The compiler ran out of stack space. This happens when a query is nested too deeply. " +
            "Simplify the query, for example by splitting it into several views.";

    /** True if 'e' or one of its causes is a StackOverflowError */
    static boolean isStackOverflow(Throwable e) {
        for (Throwable current = e; current != null; current = current.getCause()) {
            if (current instanceof StackOverflowError)
                return true;
        }
        return false;
    }

    public class Message implements IHasSourcePositionRange {
        public final SourcePositionRange context;
        public final SourcePositionRange range;
        public final boolean warning;
        public final boolean continuation;
        public final String errorType;
        public final String message;

        protected Message(
                SourcePositionRange context, IHasSourcePositionRange range,
                boolean warning, boolean continuation,
                String errorType, String message) {
            this.context = context;
            this.range = range.getPositionRange();
            this.warning = warning;
            this.errorType = errorType;
            this.message = message;
            this.continuation = continuation;
        }

        Message(SourcePositionRange context, SqlParseException e) {
            this(context, new SourcePositionRange(e.getPos()), false, false,
                    isStackOverflow(e) ? STACK_OVERFLOW : "Error parsing SQL",
                    isStackOverflow(e) ? STACK_OVERFLOW_MESSAGE : messageWithoutPosition(e));
        }

        Message(SourcePositionRange context, CalciteContextException e) {
            this(context, new SourcePositionRange(
                    new SourcePosition(e.getPosLine(), e.getPosColumn()),
                    new SourcePosition(e.getEndPosLine(), e.getEndPosColumn())),
            false, false, "Error in SQL statement",
                (e.getCause() != null) ? e.getCause().getMessage() :
                        (e.getMessage() != null) ? e.getMessage() : "");
        }

        Message(SourcePositionRange context, CalciteException e) {
            this(context, SourcePositionRange.INVALID,
                    false, false, "Error in SQL statement",
                    (e.getCause() != null) ? e.getCause().getMessage() :
                            (e.getMessage() != null) ? e.getMessage() : "");
        }

        Message(SourcePositionRange context, Throwable e) {
            this(context, SourcePositionRange.INVALID, false, false,
                    isStackOverflow(e) ? STACK_OVERFLOW :
                    "This is a bug in the compiler (please report it to the developers)",
                    isStackOverflow(e) ? STACK_OVERFLOW_MESSAGE :
                    e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName());
        }

        Message(SourcePositionRange context, BaseCompilerException e) {
            this(context, e.getPositionRange(), false, false, e.getErrorKind(), e.getMessage());
        }

        @Override
        public boolean equals(Object o) {
            if (o == null || getClass() != o.getClass()) return false;

            Message message1 = (Message) o;
            return this.warning == message1.warning &&
                    this.continuation == message1.continuation &&
                    this.context.equals(message1.context) &&
                    this.range.equals(message1.range) &&
                    this.errorType.equals(message1.errorType) &&
                    this.message.equals(message1.message);
        }

        @Override
        public int hashCode() {
            int result = context.hashCode();
            result = 31 * result + range.hashCode();
            result = 31 * result + Boolean.hashCode(warning);
            result = 31 * result + Boolean.hashCode(continuation);
            result = 31 * result + errorType.hashCode();
            result = 31 * result + message.hashCode();
            return result;
        }

        public void format(SourceFileContents contents, StringBuilder output) {
            if (this.context.isValid() && !this.continuation) {
                String fragment = contents.getFragment(this.context, true);
                if (!fragment.isEmpty()) {
                    output.append("While compiling:\n")
                            .append(fragment);
                }
            }

            SourcePositionRange range = this.range;
            if (range.isValid()) {
                String sourceFile = contents.getSourceFileName(range.start);
                if (!this.continuation) {
                    output.append(sourceFile)
                            .append(": ")
                            .append(this.errorType)
                            .append(SourceFileContents.newline());
                }
                output.append(sourceFile)
                        .append(":")
                        .append(range.start)
                        .append(": ");
            }
            if (!this.continuation) {
                if (this.warning)
                    output.append("warning:");
                else
                    output.append("error:");
                output.append(" ")
                        .append(this.errorType)
                        .append(": ");
            }
            output.append(this.message)
                    .append(SourceFileContents.newline());
            output.append(contents.getFragment(range, true));
        }

        public JsonNode toJson(SourceFileContents contents, ObjectMapper mapper) {
            ObjectNode result = mapper.createObjectNode();
            this.range.appendAsJson(result);
            result.put("warning", this.warning);
            result.put("error_type", this.errorType);
            result.put("message", this.message);
            String snippet = contents.getFragment(this.range, true);
            result.put("snippet", snippet);
            return result;
        }

        @Override
        public String toString() {
            StringBuilder builder = new StringBuilder();
            this.format(CompilerMessages.this.compiler.sources, builder);
            return builder.toString();
        }

        @Override
        public SourcePositionRange getPositionRange() {
            return this.range;
        }
    }

    public final DBSPCompiler compiler;
    public final List<Message> messages;
    final Set<Message> reported;
    public int exitCode = 0;
    public SourcePositionRange errorContext;

    public CompilerMessages(DBSPCompiler compiler) {
        this.compiler = compiler;
        this.messages = new ArrayList<>();
        this.reported = new HashSet<>();
        this.errorContext = SourcePositionRange.INVALID;
    }

    public void setErrorContext(SourcePositionRange range) {
        this.errorContext = range;
    }

    /** Successful front-end diagnostics, including suppression identity and continuation
     * state that the public diagnostic JSON does not expose. */
    public ObjectNode replaySnapshot() {
        if (this.exitCode != 0 || this.reported.size() != this.messages.size())
            throw new IllegalArgumentException("S2 replay does not support failed or cleared diagnostic histories");
        ObjectNode result = Utilities.deterministicObjectMapper().createObjectNode();
        result.set("context", this.errorContext.asJson());
        ArrayNode messages = result.putArray("messages");
        for (Message message: this.messages) {
            ObjectNode saved = messages.addObject();
            saved.set("context", message.context.asJson());
            saved.set("range", message.range.asJson());
            saved.put("warning", message.warning);
            saved.put("continuation", message.continuation);
            saved.put("type", message.errorType);
            saved.put("message", message.message);
        }
        return result;
    }

    public void restoreSnapshot(JsonNode snapshot) {
        if (!this.messages.isEmpty() || !this.reported.isEmpty() || !snapshot.path("messages").isArray())
            throw new IllegalArgumentException("Diagnostic replay requires a fresh compiler and a messages array");
        this.errorContext = SourcePositionRange.fromJson(Utilities.getProperty(snapshot, "context"));
        for (JsonNode saved: snapshot.get("messages")) {
            if (!Utilities.getBooleanProperty(saved, "warning"))
                throw new IllegalArgumentException("Cannot resume a failed front end");
            this.reportError(new Message(
                    SourcePositionRange.fromJson(Utilities.getProperty(saved, "context")),
                    SourcePositionRange.fromJson(Utilities.getProperty(saved, "range")), true,
                    Utilities.getBooleanProperty(saved, "continuation"),
                    Utilities.getStringProperty(saved, "type"), Utilities.getStringProperty(saved, "message")));
        }
    }

    public void clear() {
        this.messages.clear();
    }

    public void setExitCode(int exitCode) {
        this.exitCode = exitCode;
    }

    void reportError(Message message) {
        if (this.reported.contains(message))
            // Don't report the same error twice
            return;
        this.messages.add(message);
        this.reported.add(message);
        if (!message.warning) {
            this.setExitCode(1);
        }
    }

    public void reportProblem(IHasSourcePositionRange range, boolean warning, boolean continuation,
                              String errorType, String message) {
        Message msg = new Message(this.errorContext, range, warning, continuation, errorType, message);
        this.reportError(msg);
    }

    public void reportError(CalciteContextException e) {
        this.reportError(new Message(this.errorContext, e));
    }

    public void reportError(CalciteException e) {
        this.reportError(new Message(this.errorContext, e));
    }

    public void reportError(SqlParseException e) {
        this.reportError(new Message(this.errorContext, e));
    }

    public void reportError(BaseCompilerException e) {
        this.reportError(new Message(this.errorContext, e));
    }

    public void reportError(Throwable e) {
        this.reportError(new Message(this.errorContext, e));
    }

    public int errorCount() {
        return (int)this.messages.stream().filter(m -> !m.warning).count();
    }

    public int warningCount() {
        return (int)this.messages.stream().filter(m -> m.warning).count();
    }

    public Message getMessage(int ct) {
        return this.messages.get(ct);
    }

    public void show(PrintStream stream) {
        if (this.errorCount() +
                (this.compiler.options.ioOptions.quiet ? 0 : this.warningCount()) > 0)
            this.writeMessages(stream);
    }

    /** Long SQL lines can occur in thousands of warning snippets. Write one
     * message at a time so the complete report can exceed the JVM string limit. */
    private void writeMessages(PrintStream stream) {
        if (this.compiler.options.ioOptions.emitJsonErrors) {
            ObjectMapper mapper = Utilities.deterministicObjectMapper();
            try (JsonGenerator json = mapper.getFactory().createGenerator(
                    new OutputStreamWriter(stream, stream.charset()))) {
                json.disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET);
                json.useDefaultPrettyPrinter();
                json.writeStartArray();
                for (Message message: this.messages)
                    json.writeTree(message.toJson(this.compiler.sources, mapper));
                json.writeEndArray();
            } catch (IOException e) {
                throw new UncheckedIOException("Could not write compiler diagnostics", e);
            }
        } else {
            for (Message message: this.messages) {
                if (!this.compiler.options.ioOptions.quiet || !message.warning)
                    stream.print(message);
            }
        }
        stream.println();
    }

    @Override
    public String toString() {
        StringBuilder builder = new StringBuilder();
        if (this.compiler.options.ioOptions.emitJsonErrors) {
            JsonNode node = this.toJson(this.compiler.sources);
            builder.append(node.toPrettyString());
        } else {
            for (Message message: this.messages) {
                if (this.compiler.options.ioOptions.quiet && message.warning)
                    continue;
                message.format(this.compiler.sources, builder);
            }
        }
        return builder.toString();
    }

    public boolean isEmpty() {
        return this.messages.isEmpty();
    }

    public JsonNode toJson(SourceFileContents contents) {
        ObjectMapper mapper = Utilities.deterministicObjectMapper();
        ArrayNode result = mapper.createArrayNode();
        for (Message message: this.messages) {
            JsonNode node = message.toJson(contents, mapper);
            result.add(node);
        }
        return result;
    }

    /** Print the messages on stdout, if any */
    public void print() {
        if (this.messages.isEmpty())
            return;
        this.writeMessages(System.out);
    }
}
