package org.dbsp.sqlCompiler.compiler.frontend.connectors.config;

import org.dbsp.sqlCompiler.compiler.frontend.connectors.ConfigReporter;
import org.dbsp.sqlCompiler.compiler.frontend.connectors.IValidateConfig;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;

import javax.annotation.Nullable;

/** Configuration for reading CDC data from Postgres logical replication. */
@SuppressWarnings("unused")
public class PostgresCdcReaderConfig implements IValidateConfig {
    @JsonProperty("uri")
    public String uri = "";

    @JsonProperty("publication")
    public String publication = "";

    @JsonProperty("source_table")
    public String sourceTable = "";

    @Nullable @JsonProperty("run_source_migrations") public Boolean runSourceMigrations = null;

    // TLS fields (inlined from PostgresTlsConfig)
    @Nullable @JsonProperty("ssl_ca_pem")                    public String sslCaPem = null;
    @Nullable @JsonProperty("ssl_ca_location")               public String sslCaLocation = null;
    @Nullable @JsonProperty("ssl_client_pem")                public String sslClientPem = null;
    @Nullable @JsonProperty("ssl_client_location")           public String sslClientLocation = null;
    @Nullable @JsonProperty("ssl_client_key")                public String sslClientKey = null;
    @Nullable @JsonProperty("ssl_client_key_location")       public String sslClientKeyLocation = null;
    @Nullable @JsonProperty("ssl_certificate_chain_location") public String sslCertificateChainLocation = null;
    @Nullable @JsonProperty("verify_hostname")               public Boolean verifyHostname = null;

    @JsonProperty("batch")
    @JsonSetter(nulls = Nulls.FAIL)
    public PostgresCdcBatchConfig batch = new PostgresCdcBatchConfig();

    @JsonProperty("memory_backpressure")
    @JsonSetter(nulls = Nulls.FAIL)
    public PostgresCdcMemoryBackpressureConfig memoryBackpressure = new PostgresCdcMemoryBackpressureConfig();

    @Override
    public boolean validate(ConfigReporter reporter) {
        boolean ok = true;
        ok = ok && this.checkNonEmpty(reporter, uri, "uri");
        ok = ok && this.checkNonEmpty(reporter, publication, "publication");
        ok = ok && this.checkNonEmpty(reporter, sourceTable, "source_table");

        if (batch.memoryBudgetRatio <= 0.0 || batch.memoryBudgetRatio > 1.0) {
            reporter.warnPath("batch/memory_budget_ratio", "Invalid configuration",
                    "\"batch.memory_budget_ratio\" must be in the (0.0, 1.0] interval, got " + batch.memoryBudgetRatio);
            ok = false;
        }
        ConfigQuantity.Setting batchSize = ConfigSize.resolveRequired(reporter,
                "batch/max_size", batch.maxSize,
                "batch/max_bytes", batch.maxBytes);
        if (!ConfigQuantity.checkMinimum(reporter, batchSize, 1,
                "greater than 0, for example \"32Mi\""))
            ok = false;

        if (memoryBackpressure.activateThreshold <= 0.0 || memoryBackpressure.activateThreshold > 1.0) {
            reporter.warnPath("memory_backpressure/activate_threshold", "Invalid configuration",
                    "\"memory_backpressure.activate_threshold\" must be in the (0.0, 1.0] interval, got "
                            + memoryBackpressure.activateThreshold);
            ok = false;
        }
        if (memoryBackpressure.resumeThreshold < 0.0 || memoryBackpressure.resumeThreshold >= 1.0) {
            reporter.warnPath("memory_backpressure/resume_threshold", "Invalid configuration",
                    "\"memory_backpressure.resume_threshold\" must be in the [0.0, 1.0) interval, got "
                            + memoryBackpressure.resumeThreshold);
            ok = false;
        }
        if (memoryBackpressure.resumeThreshold >= memoryBackpressure.activateThreshold) {
            reporter.warnPath("memory_backpressure/resume_threshold", "Invalid configuration",
                    "\"memory_backpressure.resume_threshold\" (" + memoryBackpressure.resumeThreshold
                            + ") must be lower than \"memory_backpressure.activate_threshold\" ("
                            + memoryBackpressure.activateThreshold + ")");
            ok = false;
        }
        return ok;
    }
}
