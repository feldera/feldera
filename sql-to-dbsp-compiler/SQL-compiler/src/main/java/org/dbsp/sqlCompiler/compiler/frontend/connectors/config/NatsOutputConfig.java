package org.dbsp.sqlCompiler.compiler.frontend.connectors.config;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.compiler.frontend.connectors.ConfigReporter;
import org.dbsp.sqlCompiler.compiler.frontend.connectors.IValidateConfig;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;

/** Configuration for the NATS JetStream output connector. */
@SuppressWarnings("unused")
public class NatsOutputConfig implements IValidateConfig {
    /** A header added to every published message. */
    public static class Header {
        @JsonProperty("key")
        public String key = "";

        @JsonProperty("value")
        public String value = "";
    }

    @Nullable
    @JsonProperty("connection_config")
    public NatsConnectOptionsConfig connectionConfig = null;

    @JsonProperty("subject")
    public String subject = "";

    @JsonProperty("headers")
    public List<Header> headers = new ArrayList<>();

    @Nullable
    @JsonProperty("message_id")
    public NatsMessageId messageId = null;

    /**
     * How long to wait for the publish acknowledgment before the publish is retried,
     * for example {@code "5s"}. Must be at least one second.
     */
    @Nullable
    @JsonProperty("publish_timeout")
    public JsonNode publishTimeout = null;

    /** Deprecated. Use {@link #publishTimeout}. */
    @Nullable
    @JsonProperty("publish_timeout_secs")
    public JsonNode publishTimeoutSecs = null;

    @Nullable
    @JsonProperty("max_message_size")
    public Long maxMessageSize = null;

    @Override
    public boolean validate(ConfigReporter reporter) {
        boolean ok = true;
        if (subject.isBlank()) {
            reporter.warnPath("subject", "Invalid configuration",
                    "required field \"subject\" is missing or empty");
            ok = false;
        }
        // The runtime reads this field as a usize.
        if (maxMessageSize != null && maxMessageSize < 0) {
            reporter.warnPath("max_message_size", "Invalid configuration",
                    "\"max_message_size\" cannot be negative");
            ok = false;
        }
        ConfigQuantity.Setting publishTimeout = ConfigDuration.resolve(reporter,
                "publish_timeout", this.publishTimeout,
                "publish_timeout_secs", this.publishTimeoutSecs,
                ConfigDuration.NANOS_PER_SECOND);
        ok &= ConfigQuantity.checkMinimum(reporter, publishTimeout,
                ConfigDuration.NANOS_PER_SECOND, "at least 1 second, for example \"1s\"");
        if (connectionConfig == null) {
            reporter.warn("Invalid configuration",
                    "required field \"connection_config\" is missing");
            ok = false;
        } else {
            if (connectionConfig.serverUrl.isBlank()) {
                reporter.warnPath("connection_config/server_url", "Invalid configuration",
                        "required field \"connection_config.server_url\" is missing or empty");
                ok = false;
            }
            ok &= connectionConfig.validateDurations(reporter, "connection_config");
        }
        return ok;
    }
}
