package org.dbsp.sqlCompiler.compiler.frontend.connectors.config;

import org.dbsp.sqlCompiler.compiler.frontend.connectors.ConfigReporter;
import org.dbsp.sqlCompiler.compiler.frontend.connectors.IValidateConfig;
import org.dbsp.util.Utilities;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;
import java.util.List;

/** Configuration for the Delta Table input transport. */
@SuppressWarnings("unused")
public class DeltaTableReaderConfig implements IValidateConfig {
    /** A URI with this prefix names a table on a Delta Sharing server. */
    static final String DELTA_SHARING_URI_PREFIX = "delta-sharing://";

    @JsonProperty("uri")
    public String uri = "";

    /** Required. */
    @Nullable
    @JsonProperty("mode")
    public DeltaTableIngestMode mode = null;

    @JsonProperty("transaction_mode")
    public DeltaTableTransactionMode transactionMode = DeltaTableTransactionMode.Always;

    @Nullable
    @JsonProperty("timestamp_column")
    public String timestampColumn = null;

    @Nullable
    @JsonProperty("filter")
    public String filter = null;

    @JsonProperty("skip_unused_columns")
    public boolean skipUnusedColumns = false;

    /** Only valid when {@code mode} is {@code snapshot} or {@code snapshot_and_follow}. */
    @Nullable
    @JsonProperty("snapshot_filter")
    public String snapshotFilter = null;

    @Nullable
    @JsonAlias("start_version")
    @JsonProperty("version")
    public Long version = null;

    @Nullable
    @JsonAlias("start_datetime")
    @JsonProperty("datetime")
    public String datetime = null;

    @Nullable
    @JsonProperty("end_version")
    public Long endVersion = null;

    /** Only valid in {@code cdc} mode. */
    @Nullable
    @JsonProperty("cdc_delete_filter")
    public String cdcDeleteFilter = null;

    /** Only valid in {@code cdc} mode. */
    @Nullable
    @JsonProperty("cdc_order_by")
    public String cdcOrderBy = null;

    @JsonProperty("num_parsers")
    public int numParsers = 4;

    @Nullable
    @JsonProperty("max_concurrent_readers")
    public Long maxConcurrentReaders = null;

    @JsonProperty("verbose")
    public int verbose = 0;

    @Nullable
    @JsonProperty("max_retries")
    public Long maxRetries = null;

    /** Required when {@code uri} names a table on a Delta Sharing server. */
    @Nullable
    @JsonProperty("delta_sharing_endpoint")
    public String deltaSharingEndpoint = null;

    /** One of the three authentication methods of a Delta Sharing server. */
    @Nullable
    @JsonProperty("delta_sharing_bearer_token")
    public String deltaSharingBearerToken = null;

    /** One of the three authentication methods of a Delta Sharing server. */
    @Nullable
    @JsonProperty("delta_sharing_token_file")
    public String deltaSharingTokenFile = null;

    /**
     * One of the three authentication methods of a Delta Sharing server.
     * It needs the three {@code delta_sharing_client_*} properties.
     */
    @Nullable
    @JsonProperty("delta_sharing_token_endpoint")
    public String deltaSharingTokenEndpoint = null;

    @Nullable
    @JsonProperty("delta_sharing_client_id")
    public String deltaSharingClientId = null;

    @Nullable
    @JsonProperty("delta_sharing_client_pem")
    public String deltaSharingClientPem = null;

    @Nullable
    @JsonProperty("delta_sharing_client_key")
    public String deltaSharingClientKey = null;

    /** Absorbs flattened {@code object_store_config} keys so they are not rejected as unknown. */
    @JsonAnySetter
    public void setObjectStoreOption(String key, Object value) {}

    @Override
    public boolean validate(ConfigReporter reporter) {
        boolean ok = true;
        if (mode == null) {
            reporter.warn("Invalid configuration", "required field \"mode\" is missing");
            return false;
        }
        if (version != null && datetime != null) {
            reporter.warnPath("version", "Invalid configuration",
                    "\"version\" and \"datetime\" are mutually exclusive");
            ok = false;
        }
        if (snapshotFilter != null
                && mode != DeltaTableIngestMode.Snapshot
                && mode != DeltaTableIngestMode.SnapshotAndFollow) {
            reporter.warnPath("snapshot_filter", "Invalid configuration",
                    "\"snapshot_filter\" is only valid with \"mode\": \"snapshot\" or \"snapshot_and_follow\"");
            ok = false;
        }
        if (cdcDeleteFilter != null && mode != DeltaTableIngestMode.Cdc) {
            reporter.warnPath("cdc_delete_filter", "Invalid configuration",
                    "\"cdc_delete_filter\" is only valid with \"mode\": \"cdc\"");
            ok = false;
        }
        if (cdcOrderBy != null && mode != DeltaTableIngestMode.Cdc) {
            reporter.warnPath("cdc_order_by", "Invalid configuration",
                    "\"cdc_order_by\" is only valid with \"mode\": \"cdc\"");
            ok = false;
        }
        ok = ok && this.checkNonEmpty(reporter, this.uri, "uri");
        ok = this.validateDeltaSharing(reporter) && ok;
        return ok;
    }

    /** A Delta Sharing property: its name in the configuration, and its value if it is set. */
    private record Property(String name, @Nullable String value) {
        boolean isSet() {
            return this.value != null;
        }

        String quotedName() {
            return Utilities.doubleQuote(this.name, false);
        }
    }

    /** True if the compiler cannot read {@code value} because it holds a secret reference. */
    private static boolean hasReference(String value) {
        return value.contains("${");
    }

    /**
     * True if {@code name} has the form {@code <share>.<schema>.<table>}.
     * The share can contain periods; the schema and the table cannot.
     */
    private static boolean isSharedTableName(String name) {
        int tableDot = name.lastIndexOf('.');
        int schemaDot = name.lastIndexOf('.', tableDot - 1);
        return schemaDot > 0 && tableDot > schemaDot + 1 && tableDot < name.length() - 1;
    }

    /** Warns if {@code url} is set to a URL that does not start with {@code https://}. */
    private static boolean checkHttps(ConfigReporter reporter, Property url) {
        String https = "https://";
        if (url.value == null || hasReference(url.value)
                || url.value.regionMatches(true, 0, https, 0, https.length()))
            return true;
        reporter.warnPath(url.name, "Invalid configuration",
                url.quotedName() + " must be an \"https://\" URL");
        return false;
    }

    /**
     * Checks the Delta Sharing properties. Without a {@code delta-sharing://} URI none of
     * them is valid. With one, the URI must name a share, a schema and a table, the endpoint
     * is required, and exactly one authentication method must be complete.
     */
    private boolean validateDeltaSharing(ConfigReporter reporter) {
        Property endpoint = new Property("delta_sharing_endpoint", this.deltaSharingEndpoint);
        Property tokenEndpoint = new Property(
                "delta_sharing_token_endpoint", this.deltaSharingTokenEndpoint);
        List<Property> methods = List.of(
                new Property("delta_sharing_bearer_token", this.deltaSharingBearerToken),
                new Property("delta_sharing_token_file", this.deltaSharingTokenFile),
                tokenEndpoint);
        List<Property> clientCertificate = List.of(
                new Property("delta_sharing_client_id", this.deltaSharingClientId),
                new Property("delta_sharing_client_pem", this.deltaSharingClientPem),
                new Property("delta_sharing_client_key", this.deltaSharingClientKey));
        String uriForm = "\"" + DELTA_SHARING_URI_PREFIX + "<share>.<schema>.<table>\"";
        boolean ok = true;

        if (!this.uri.startsWith(DELTA_SHARING_URI_PREFIX)) {
            // A secret reference can stand for a Delta Sharing URI.
            if (hasReference(this.uri))
                return true;
            for (List<Property> group : List.of(List.of(endpoint), methods, clientCertificate)) {
                for (Property property : group) {
                    if (property.isSet()) {
                        reporter.warnPath(property.name, "Invalid configuration",
                                property.quotedName() + " is only valid when \"uri\" has the form "
                                        + uriForm);
                        ok = false;
                    }
                }
            }
            return ok;
        }

        if (!isSharedTableName(this.uri.substring(DELTA_SHARING_URI_PREFIX.length()))) {
            reporter.warnPath("uri", "Invalid configuration",
                    "invalid Delta Sharing table URI: expected " + uriForm);
            ok = false;
        }
        if (!endpoint.isSet()) {
            reporter.warnPath("uri", "Invalid configuration",
                    "a \"" + DELTA_SHARING_URI_PREFIX + "\" table URI requires "
                            + endpoint.quotedName());
            ok = false;
        }
        ok = checkHttps(reporter, endpoint) && ok;
        ok = checkHttps(reporter, tokenEndpoint) && ok;

        String methodNames = "\"delta_sharing_bearer_token\", \"delta_sharing_token_file\", and "
                + "\"delta_sharing_token_endpoint\"";
        long methodCount = methods.stream().filter(Property::isSet).count();
        if (methodCount == 0) {
            reporter.warnPath("uri", "Invalid configuration",
                    "a \"" + DELTA_SHARING_URI_PREFIX + "\" table URI requires one of "
                            + methodNames);
            ok = false;
        } else if (methodCount > 1) {
            reporter.warn("Invalid configuration", "set only one of " + methodNames);
            ok = false;
        }

        for (Property property : clientCertificate) {
            if (tokenEndpoint.isSet() && !property.isSet()) {
                reporter.warnPath(tokenEndpoint.name, "Invalid configuration",
                        tokenEndpoint.quotedName() + " requires " + property.quotedName());
                ok = false;
            } else if (!tokenEndpoint.isSet() && property.isSet()) {
                reporter.warnPath(property.name, "Invalid configuration",
                        property.quotedName() + " requires " + tokenEndpoint.quotedName());
                ok = false;
            }
        }
        return ok;
    }
}
