package org.dbsp.sqlCompiler.compiler.frontend.connectors.config;

import org.dbsp.sqlCompiler.compiler.frontend.connectors.ConfigReporter;
import org.dbsp.sqlCompiler.compiler.frontend.connectors.IValidateConfig;

import com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;
import java.util.HashMap;
import java.util.Map;

/** Configuration for the ClickHouse input connector. */
@SuppressWarnings("unused")
public class ClickHouseReaderConfig implements IValidateConfig {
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

    @Nullable
    @JsonProperty("filter")
    public String filter = null;

    @JsonProperty("num_parsers")
    public long numParsers = 4;

    @JsonProperty("settings")
    public Map<String, String> settings = new HashMap<>();

    @JsonProperty("transaction")
    public boolean transaction = false;

    @Override
    public boolean validate(ConfigReporter reporter) {
        boolean ok = true;
        String[][] required = {{"url", url}, {"user", user}, {"database", database}, {"table", table}};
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
        if (filter != null && filter.isBlank()) {
            reporter.warnPath("filter", "Invalid configuration", "\"filter\" cannot be empty");
            ok = false;
        }
        if (numParsers <= 0) {
            reporter.warnPath("num_parsers", "Invalid configuration",
                    "\"num_parsers\" must be greater than 0");
            ok = false;
        }
        return ok;
    }
}
