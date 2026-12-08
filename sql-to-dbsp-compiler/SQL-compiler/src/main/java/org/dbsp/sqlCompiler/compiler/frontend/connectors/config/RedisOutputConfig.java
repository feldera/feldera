package org.dbsp.sqlCompiler.compiler.frontend.connectors.config;

import org.dbsp.sqlCompiler.compiler.frontend.connectors.ConfigReporter;
import org.dbsp.sqlCompiler.compiler.frontend.connectors.IValidateConfig;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import javax.annotation.Nullable;

/** Configuration for the Redis output connector. */
@SuppressWarnings("unused")
public class RedisOutputConfig implements IValidateConfig {
    /** The largest value of {@code max_retries}: the runtime holds it in a {@code u32}. */
    private static final long MAX_RETRIES_LIMIT = 0xFFFF_FFFFL;

    @JsonProperty("connection_string")
    public String connectionString = "";

    @JsonProperty("key_separator")
    public String keySeparator = ":";

    // TLS fields (inlined from TlsConfig)
    @Nullable @JsonProperty("ssl_ca_pem")                    public String sslCaPem = null;
    @Nullable @JsonProperty("ssl_ca_location")               public String sslCaLocation = null;
    @Nullable @JsonProperty("ssl_client_pem")                public String sslClientPem = null;
    @Nullable @JsonProperty("ssl_client_location")           public String sslClientLocation = null;
    @Nullable @JsonProperty("ssl_client_key")                public String sslClientKey = null;
    @Nullable @JsonProperty("ssl_client_key_location")       public String sslClientKeyLocation = null;
    @Nullable @JsonProperty("ssl_certificate_chain_location") public String sslCertificateChainLocation = null;
    @Nullable @JsonProperty("verify_hostname")               public Boolean verifyHostname = null;

    /** Retries of a batch after its first attempt; {@code null} for no limit. */
    @Nullable
    @JsonProperty("max_retries")
    public Long maxRetries = 10L;

    /** Time limit for each network operation, for example {@code "60s"}. */
    @Nullable
    @JsonProperty("timeout")
    public JsonNode timeout = null;

    @Override
    public boolean validate(ConfigReporter reporter) {
        boolean ok = ConfigDuration.check(reporter, "timeout", this.timeout);
        if (maxRetries != null && (maxRetries < 0 || maxRetries > MAX_RETRIES_LIMIT)) {
            reporter.warnPath("max_retries", "Invalid configuration",
                    "\"max_retries\" must be between 0 and " + MAX_RETRIES_LIMIT
                            + ", or null for no limit; got " + maxRetries);
            ok = false;
        }
        return ok;
    }
}
