package org.dbsp.sqlCompiler.compiler.frontend.connectors.config;

import org.dbsp.sqlCompiler.compiler.frontend.connectors.ConfigReporter;
import org.dbsp.sqlCompiler.compiler.frontend.connectors.IValidateConfig;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import javax.annotation.Nullable;
import java.math.BigInteger;

/** Configuration for the Redis output connector. */
@SuppressWarnings("unused")
public class RedisOutputConfig implements IValidateConfig {
    /** The largest value of {@code max_retries}: the runtime holds it in a {@code u32}. */
    private static final BigInteger MAX_RETRIES_LIMIT = BigInteger.valueOf(0xFFFF_FFFFL);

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

    /**
     * Retries of a batch after its first attempt: absent for the default of 10,
     * {@code null} for no limit.  Held as a node so that a string or a fraction is
     * reported, as the runtime rejects them.
     */
    @Nullable
    @JsonProperty("max_retries")
    public JsonNode maxRetries = null;

    /** Time limit for each network operation, for example {@code "10s"}. */
    @Nullable
    @JsonProperty("timeout")
    public JsonNode timeout = null;

    /**
     * Largest size of one Redis transaction, for example {@code "256Mi"}: absent or
     * {@code null} to write each batch as one transaction.
     */
    @Nullable
    @JsonProperty("max_transaction_size")
    public JsonNode maxTransactionSize = null;

    @Override
    public boolean validate(ConfigReporter reporter) {
        return validateMaxRetries(reporter) & validateTimeout(reporter)
                & validateMaxTransactionSize(reporter);
    }

    private boolean validateMaxRetries(ConfigReporter reporter) {
        if (maxRetries == null || maxRetries.isNull())
            return true;
        if (maxRetries.isIntegralNumber()) {
            BigInteger value = maxRetries.bigIntegerValue();
            if (value.signum() >= 0 && value.compareTo(MAX_RETRIES_LIMIT) <= 0)
                return true;
        }
        reporter.warnPath("max_retries", "Invalid configuration",
                "\"max_retries\" must be a whole number between 0 and " + MAX_RETRIES_LIMIT
                        + ", or null for no limit; got " + maxRetries);
        return false;
    }

    /** The runtime reads {@code timeout} as a duration string only, never as a number. */
    private boolean validateTimeout(ConfigReporter reporter) {
        if (timeout == null || timeout.isNull())
            return true;
        if (!timeout.isTextual()) {
            reporter.warnPath("timeout", "Invalid configuration",
                    "\"timeout\" must be a duration string, for example \"10s\"; got " + timeout);
            return false;
        }
        ConfigQuantity.Setting setting = ConfigDuration.resolve(
                reporter, "timeout", timeout, "timeout", null, ConfigDuration.NANOS_PER_SECOND);
        if (setting == null)
            return false;
        return ConfigQuantity.checkMinimum(reporter, setting, 1, "greater than 0, for example \"10s\"");
    }

    /** The runtime reads {@code max_transaction_size} as a size string only, never as a number. */
    private boolean validateMaxTransactionSize(ConfigReporter reporter) {
        if (maxTransactionSize == null || maxTransactionSize.isNull())
            return true;
        if (!maxTransactionSize.isTextual()) {
            reporter.warnPath("max_transaction_size", "Invalid configuration",
                    "\"max_transaction_size\" must be a size string, for example \"256Mi\"; got "
                            + maxTransactionSize);
            return false;
        }
        ConfigQuantity.Setting setting = ConfigSize.resolve(
                reporter, "max_transaction_size", maxTransactionSize);
        if (setting == null)
            return false;
        return ConfigQuantity.checkMinimum(reporter, setting, 1, "greater than 0, for example \"256Mi\"");
    }
}
