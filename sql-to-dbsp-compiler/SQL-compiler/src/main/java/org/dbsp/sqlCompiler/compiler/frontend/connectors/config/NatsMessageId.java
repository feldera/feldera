package org.dbsp.sqlCompiler.compiler.frontend.connectors.config;

import com.fasterxml.jackson.annotation.JsonProperty;

/** How the NATS output connector sets the {@code Nats-Msg-Id} header of each message. */
@SuppressWarnings("unused")
public enum NatsMessageId {
    @JsonProperty("content_hash") ContentHash,
    @JsonProperty("none") None
}
