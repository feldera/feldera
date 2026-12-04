package org.dbsp.sqlCompiler.compiler.frontend.connectors.config;

import org.dbsp.sqlCompiler.compiler.frontend.connectors.ConfigReporter;
import org.dbsp.sqlCompiler.compiler.frontend.connectors.IValidateConfig;

import com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;
import java.util.HashMap;
import java.util.Map;

/** Configuration for the ClickHouse output connector. */
@SuppressWarnings("unused")
public class ClickHouseWriterConfig implements IValidateConfig {
    @JsonProperty("url")
    public String url = "";

    @JsonProperty("user")
    public String user = "default";

    @Nullable
    @JsonProperty("password")
    public String password = null;

    @JsonProperty("database")
    public String database = "default";

    @JsonProperty("table")
    public String table = "";

    @JsonProperty("version_column")
    public String versionColumn = "_version";

    @JsonProperty("is_deleted_column")
    public String isDeletedColumn = "_is_deleted";

    @JsonProperty("format")
    public String format = "arrow";
    @JsonProperty("max_buffer_size_bytes")
    public long maxBufferSizeBytes = 16 * 1024 * 1024;
    @JsonProperty("max_rows_per_insert")
    public long maxRowsPerInsert = 100_000;
    @JsonProperty("max_concurrent_inserts")
    public long maxConcurrentInserts = 4;
    @JsonProperty("threads")
    public long threads = 1;

    @Nullable
    @JsonProperty("max_retries")
    public Integer maxRetries = 10;

    @JsonProperty("settings")
    public Map<String, String> settings = new HashMap<>();

    @Override
    public boolean validate(ConfigReporter reporter) {
        boolean ok = true;
        String[][] required = {
                {"url", url}, {"user", user}, {"database", database}, {"table", table},
                {"version_column", versionColumn}, {"is_deleted_column", isDeletedColumn}};
        for (String[] field : required) {
            if (field[1].isBlank()) {
                reporter.warnPath(field[0], "Invalid configuration",
                        "\"" + field[0] + "\" cannot be empty");
                ok = false;
            }
        }
        if (!url.isBlank() && !url.startsWith("http://") && !url.startsWith("https://")) {
            reporter.warnPath("url", "Invalid configuration",
                    "\"url\" must start with \"http://\" or \"https://\"");
            ok = false;
        }
        if (versionColumn.equals(isDeletedColumn)) {
            reporter.warn("Invalid configuration",
                    "\"version_column\" and \"is_deleted_column\" must be different");
            ok = false;
        }
        if (!format.equals("arrow") && !format.equals("json")) {
            reporter.warnPath("format", "Invalid configuration",
                    "\"format\" must be \"arrow\" or \"json\"");
            ok = false;
        }
        Object[][] positive = {
                {"max_buffer_size_bytes", maxBufferSizeBytes},
                {"max_rows_per_insert", maxRowsPerInsert},
                {"max_concurrent_inserts", maxConcurrentInserts},
                {"threads", threads}};
        for (Object[] field : positive) {
            if ((long) field[1] <= 0) {
                reporter.warnPath((String) field[0], "Invalid configuration",
                        "\"" + field[0] + "\" must be greater than 0");
                ok = false;
            }
        }
        return ok;
    }
}
