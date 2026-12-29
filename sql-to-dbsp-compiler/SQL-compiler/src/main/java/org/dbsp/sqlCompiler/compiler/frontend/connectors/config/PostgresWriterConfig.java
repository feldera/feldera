package org.dbsp.sqlCompiler.compiler.frontend.connectors.config;

import org.dbsp.sqlCompiler.compiler.frontend.connectors.ConfigReporter;
import org.dbsp.sqlCompiler.compiler.frontend.connectors.IValidateConfig;

import com.fasterxml.jackson.annotation.JsonProperty;

import com.fasterxml.jackson.databind.JsonNode;

import javax.annotation.Nullable;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

/** Configuration for the Postgres output connector. */
@SuppressWarnings("unused")
public class PostgresWriterConfig implements IValidateConfig {
    private static final String DEFAULT_CDC_OP_COLUMN = "__feldera_op";
    private static final String DEFAULT_CDC_TS_COLUMN = "__feldera_ts";

    /** The runtime reads "max_retries" as a u32. */
    private static final long MAX_RETRIES_LIMIT = 4294967295L;

    private static final String EXTRA_COLUMNS = "extra_columns";
    // The fields of an "extra_columns" entry that is an object.
    private static final String EXTRA_COLUMN_NAME = "name";
    private static final String EXTRA_COLUMN_ON_INSERT = "on_insert";
    private static final String EXTRA_COLUMN_ON_UPDATE = "on_update";
    private static final Set<String> EXTRA_COLUMN_FIELDS =
            Set.of(EXTRA_COLUMN_NAME, EXTRA_COLUMN_ON_INSERT, EXTRA_COLUMN_ON_UPDATE);
    /** The only policy that "on_insert" and "on_update" accept. */
    private static final String EXTRA_COLUMN_POLICY_DEFAULT = "default";

    private static final String INVALID_CONFIGURATION = "Invalid configuration";
    private static final String EXTRA_COLUMN_NOT_NAME_OR_OBJECT =
            "Expected a column name or an object such as {"
            + quote(EXTRA_COLUMN_NAME) + ": \"updated_at\", "
            + quote(EXTRA_COLUMN_ON_UPDATE) + ": " + quote(EXTRA_COLUMN_POLICY_DEFAULT) + "}";
    private static final String EXTRA_COLUMN_EXPECTED_FIELDS =
            "expected " + quote(EXTRA_COLUMN_NAME) + ", " + quote(EXTRA_COLUMN_ON_INSERT)
            + ", or " + quote(EXTRA_COLUMN_ON_UPDATE);
    private static final String EXTRA_COLUMN_NAME_NOT_STRING =
            quote(EXTRA_COLUMN_NAME) + " must be a string that names a PostgreSQL column";
    private static final String EXTRA_COLUMN_NAME_BLANK =
            "A PostgreSQL column name cannot be empty or blank";
    private static final String EXTRA_COLUMN_NAME_HAS_NUL =
            "A PostgreSQL column name cannot contain a NUL character";
    private static final String EXTRA_COLUMN_ON_UPDATE_IN_CDC =
            quote(EXTRA_COLUMN_ON_UPDATE) + " is not supported in CDC mode";

    @JsonProperty("uri")
    public String uri = "";

    @JsonProperty("table")
    public String table = "";

    @JsonProperty("mode")
    public PostgresWriteMode mode = PostgresWriteMode.Materialized;

    @JsonProperty("cdc_op_column")
    public String cdcOpColumn = DEFAULT_CDC_OP_COLUMN;

    @JsonProperty("cdc_ts_column")
    public String cdcTsColumn = DEFAULT_CDC_TS_COLUMN;

    // TLS fields (inlined from TlsConfig)
    @Nullable @JsonProperty("ssl_ca_pem")                    public String sslCaPem = null;
    @Nullable @JsonProperty("ssl_ca_location")               public String sslCaLocation = null;
    @Nullable @JsonProperty("ssl_client_pem")                public String sslClientPem = null;
    @Nullable @JsonProperty("ssl_client_location")           public String sslClientLocation = null;
    @Nullable @JsonProperty("ssl_client_key")                public String sslClientKey = null;
    @Nullable @JsonProperty("ssl_client_key_location")       public String sslClientKeyLocation = null;
    @Nullable @JsonProperty("ssl_certificate_chain_location") public String sslCertificateChainLocation = null;
    @Nullable @JsonProperty("verify_hostname")               public Boolean verifyHostname = null;

    @Nullable
    @JsonProperty("max_records_in_buffer")
    public Long maxRecordsInBuffer = null;

    /** Size of the buffer of one operation, for example {@code "1Mi"}. */
    @Nullable
    @JsonProperty("max_buffer_size")
    public JsonNode maxBufferSize = null;

    /** Deprecated; use {@link #maxBufferSize}. */
    @Nullable
    @JsonProperty("max_buffer_size_bytes")
    public JsonNode maxBufferSizeBytes = null;

    @JsonProperty("on_conflict_do_nothing")
    public boolean onConflictDoNothing = false;

    @JsonProperty("threads")
    public int threads = 1;

    /** Number of times a worker writes a batch again after a failure that can go away. */
    @Nullable
    @JsonProperty("max_retries")
    public Long maxRetries = null;

    /**
     * How long a statement of a batch waits for a lock, for example {@code "30s"}.
     * {@code "0s"} sends no setting.
     */
    @Nullable
    @JsonProperty("lock_timeout")
    public JsonNode lockTimeout = null;

    /**
     * How long the server lets a worker's connection stay idle inside a transaction,
     * for example {@code "5m"}.  {@code "0s"} sends no setting.
     */
    @Nullable
    @JsonProperty("idle_in_transaction_timeout")
    public JsonNode idleInTransactionTimeout = null;

    @Nullable
    @JsonProperty(EXTRA_COLUMNS)
    public List<JsonNode> extraColumns = null;

    /** Time limit for the answer of PostgreSQL to one call, for example {@code "5m"}. */
    @Nullable
    @JsonProperty("response_timeout")
    public JsonNode responseTimeout = null;

    @Override
    public boolean validate(ConfigReporter reporter) {
        boolean ok = true;
        ConfigQuantity.Setting bufferSize = ConfigSize.resolveRequired(reporter,
                "max_buffer_size", this.maxBufferSize,
                "max_buffer_size_bytes", this.maxBufferSizeBytes);
        if (!ConfigQuantity.checkMinimum(reporter, bufferSize, 1,
                "greater than 0, for example \"1Mi\""))
            ok = false;
        if (!validateExtraColumns(reporter))
            ok = false;
        switch (mode) {
            case Cdc -> {
                if (cdcOpColumn.isBlank()) {
                    reporter.warnPath("cdc_op_column", "Invalid configuration",
                            "\"cdc_op_column\" cannot be empty in CDC mode");
                    ok = false;
                } else if (!cdcOpColumn.chars().allMatch(c -> c < 128)) {
                    reporter.warnPath("cdc_op_column", "Invalid configuration",
                            "\"cdc_op_column\" must contain only ASCII characters");
                    ok = false;
                }
                if (cdcTsColumn.isBlank()) {
                    reporter.warnPath("cdc_ts_column", "Invalid configuration",
                            "\"cdc_ts_column\" cannot be empty in CDC mode");
                    ok = false;
                } else if (!cdcTsColumn.chars().allMatch(c -> c < 128)) {
                    reporter.warnPath("cdc_ts_column", "Invalid configuration",
                            "\"cdc_ts_column\" must contain only ASCII characters");
                    ok = false;
                }
                if (onConflictDoNothing) {
                    reporter.warnPath("on_conflict_do_nothing", "Invalid configuration",
                            "\"on_conflict_do_nothing\" is not supported in CDC mode");
                    ok = false;
                }
            }
            case Materialized -> {
                if (!cdcTsColumn.equals(DEFAULT_CDC_TS_COLUMN) && !cdcTsColumn.isBlank()) {
                    reporter.warnPath("cdc_ts_column", "Invalid configuration",
                            "\"cdc_ts_column\" must not be set in MATERIALIZED mode");
                    ok = false;
                }
                if (!cdcOpColumn.equals(DEFAULT_CDC_OP_COLUMN) && !cdcOpColumn.isBlank()) {
                    reporter.warnPath("cdc_op_column", "Invalid configuration",
                            "\"cdc_op_column\" must not be set in MATERIALIZED mode");
                    ok = false;
                }
            }
        }
        if (threads == 0) {
            reporter.warnPath("threads", "Invalid configuration",
                    "\"threads\" must be at least 1");
            ok = false;
        }
        if (maxRetries != null && (maxRetries < 0 || maxRetries > MAX_RETRIES_LIMIT)) {
            reporter.warnPath("max_retries", INVALID_CONFIGURATION,
                    "\"max_retries\" must be between 0 and " + MAX_RETRIES_LIMIT);
            ok = false;
        }
        if (!ConfigDuration.check(reporter, "lock_timeout", this.lockTimeout))
            ok = false;
        if (!ConfigDuration.check(reporter,
                "idle_in_transaction_timeout", this.idleInTransactionTimeout))
            ok = false;
        if (!ConfigDuration.check(reporter, "response_timeout", this.responseTimeout))
            ok = false;
        return ok;
    }

    /** Reports the first invalid entry of "extra_columns".
     * @return True if every entry is valid. */
    private boolean validateExtraColumns(ConfigReporter reporter) {
        if (extraColumns == null)
            return true;
        for (JsonNode column : extraColumns) {
            String error = extraColumnError(column);
            if (error != null) {
                reporter.warnPath(EXTRA_COLUMNS, INVALID_CONFIGURATION, error);
                return false;
            }
        }
        return true;
    }

    /** Describes why an "extra_columns" entry is invalid.
     * @return Null if the entry is valid. */
    @Nullable
    private String extraColumnError(JsonNode column) {
        if (column.isTextual())
            return extraColumnNameError(column.textValue());
        if (!column.isObject())
            return EXTRA_COLUMN_NOT_NAME_OR_OBJECT;

        String unknownField = firstUnknownField(column);
        if (unknownField != null)
            return "Unknown field " + quote(unknownField) + "; " + EXTRA_COLUMN_EXPECTED_FIELDS;
        if (!column.path(EXTRA_COLUMN_NAME).isTextual())
            return EXTRA_COLUMN_NAME_NOT_STRING;
        String name = column.get(EXTRA_COLUMN_NAME).textValue();
        String nameError = extraColumnNameError(name);
        if (nameError != null)
            return nameError;

        for (String policyField : List.of(EXTRA_COLUMN_ON_INSERT, EXTRA_COLUMN_ON_UPDATE)) {
            if (column.has(policyField) && !isDefaultPolicy(column.get(policyField)))
                return quote(policyField) + " must be " + quote(EXTRA_COLUMN_POLICY_DEFAULT);
        }
        // Omitting a column from INSERT already gives it its default.
        if (!column.has(EXTRA_COLUMN_ON_UPDATE))
            return "extra column '" + name + "' has no effect: set `on_update`";
        if (mode == PostgresWriteMode.Cdc)
            return EXTRA_COLUMN_ON_UPDATE_IN_CDC;
        return null;
    }

    /** Describes why PostgreSQL cannot accept {@code name} as a column name.
     * @return Null if the name is valid. */
    @Nullable
    private static String extraColumnNameError(String name) {
        if (name.isBlank())
            return EXTRA_COLUMN_NAME_BLANK;
        if (name.indexOf('\0') >= 0)
            return EXTRA_COLUMN_NAME_HAS_NUL;
        return null;
    }

    /** Finds a field of an "extra_columns" object that the connector does not define.
     * @return Null if the connector defines every field. */
    @Nullable
    private static String firstUnknownField(JsonNode column) {
        for (Iterator<String> fields = column.fieldNames(); fields.hasNext(); ) {
            String field = fields.next();
            if (!EXTRA_COLUMN_FIELDS.contains(field))
                return field;
        }
        return null;
    }

    private static boolean isDefaultPolicy(JsonNode policy) {
        return EXTRA_COLUMN_POLICY_DEFAULT.equals(policy.textValue());
    }

    /** Wraps a field name or value in double quotes for an error message. */
    private static String quote(String text) {
        return '"' + text + '"';
    }
}
