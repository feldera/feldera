package org.dbsp.sqlCompiler.compiler.frontend.connectors;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.compiler.errors.SourcePositionRange;
import org.dbsp.sqlCompiler.compiler.frontend.statements.CreateTableStatement;
import org.dbsp.util.Properties;
import org.dbsp.util.Result;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The connectors of a relation, as the data lineage shows them.
 *
 * <p>The connector JSON can contain credentials. This class reads only an allow-list of
 * fields for each transport. It builds a display URI ({@code endpoint}) and a system name
 * ({@code origin}) with no user, password, query or fragment. The only exception is the user part
 * of an Azure URI that is a valid container name, as in {@code abfss://container@account/path}.
 * When a value cannot be parsed, the endpoint or origin is null. The class never copies a raw
 * value as a fallback. */
public final class ConnectorLineage {
    private ConnectorLineage() {}

    /** A connector of a relation.
     * @param name      The "name" of the connector, else {@code unnamed-<position>}.
     * @param transport The transport name, or empty when it is missing.
     * @param format    The format name, or null when there is no format.
     * @param external  False for the transports that make data inside the pipeline.
     * @param endpoint  The sanitized display URI, or null when there is no safe value.
     * @param origin    The system that the connector reads or writes, such as a Kafka cluster or
     *                  a bucket. Connectors with the same origin can be shown as one group.
     *                  Null when the system is not known.
     * @param span      The source range of the connector object, or null if unknown. */
    public record Entry(String name, String transport, @Nullable String format, boolean external,
                        List<String> labels, @Nullable String endpoint, @Nullable String origin,
                        @Nullable SourcePositionRange span) {}

    /** Transports that make the data inside the pipeline or drop it. */
    static final Set<String> INTERNAL_TRANSPORTS = Set.of(
            "datagen", "nexmark", "clock_input", "empty_input", "null_output");

    // Same syntax as the references that crates/feldera-types/src/secret_ref.rs accepts.
    static final String DNS_LABEL = "[a-z0-9]+(-[a-z0-9]+)*";
    static final Pattern REFERENCE = Pattern.compile(
            "\\$\\{secret:kubernetes:" + DNS_LABEL + "/" + DNS_LABEL + "}|\\$\\{env:[a-zA-Z_][a-zA-Z0-9_]*}");
    static final Pattern SCHEME = Pattern.compile("[a-zA-Z][a-zA-Z0-9+.-]*");
    /** Azure schemes, where the user part of the URI is the container name. */
    static final Set<String> AZURE_SCHEMES = Set.of("abfs", "abfss", "wasb", "wasbs");
    /** An Azure container name: 3 to 63 lower-case letters, digits and single hyphens, or a system
     * container. A key or a token in the user part does not match. */
    static final Pattern AZURE_CONTAINER = Pattern.compile(
            "\\$root|\\$logs|\\$web|(?=[a-z0-9-]{3,63}$)[a-z0-9](?:-?[a-z0-9])*");
    /** An AWS region name, such as {@code eu-west-1}. */
    static final Pattern AWS_REGION = Pattern.compile("[a-z0-9-]+");
    /** Ports that an origin omits, because the scheme uses them when the URI has no port. */
    static final Map<String, String> DEFAULT_PORTS = Map.of(
            "kafka", "9092", "postgres", "5432", "redis", "6379", "rediss", "6379",
            "nats", "4222", "http", "80", "https", "443");
    /** The transports that exchange data through the API of the pipeline. */
    static final Set<String> PIPELINE_API_TRANSPORTS = Set.of("http_input", "http_output", "ad_hoc_input");
    static final String PIPELINE_API_ORIGIN = "api:pipeline";
    /** A key=value item of a libpq connection string. The value can be quoted.
     * An unquoted value cannot start with a quote, so a quote with no end is not parsed. */
    static final Pattern LIBPQ_ITEM = Pattern.compile("(\\w+)\\s*=\\s*('(?:[^'\\\\]|\\\\.)*'|[^'\\s]\\S*|)");

    /** The connectors in the "connectors" property, in order. Empty when there is no such property. */
    public static List<Entry> extract(@Nullable Properties properties) {
        List<Entry> result = new ArrayList<>();
        if (properties == null)
            return result;
        String json = properties.getPropertyValue(CreateTableStatement.CONNECTORS);
        if (json == null)
            return result;
        Result<JsonNode> parsed = Utilities.validateJson(json);
        // The front-end has already validated the property.
        if (parsed.isErr() || !parsed.ok().isArray())
            return result;
        SourcePositionRange valuePosition = properties.getPropertyValuePosition(CreateTableStatement.CONNECTORS);
        int position = 0;
        for (JsonNode connector: parsed.ok()) {
            SourcePositionRange span = null;
            if (valuePosition.isValid()) {
                SourcePositionRange range = Utilities.jsonPointerRange(json, "/" + position);
                if (range != null)
                    span = range.relativeTo(valuePosition.start);
            }
            result.add(extractEntry(connector, position, span));
            position++;
        }
        return result;
    }

    static Entry extractEntry(JsonNode connector, int position, @Nullable SourcePositionRange span) {
        String name = text(connector, "name");
        if (name == null)
            // Same default as determine_connector_endpoint_names in the pipeline manager.
            name = "unnamed-" + position;
        JsonNode transport = connector.path("transport");
        String transportName = text(transport, "name");
        if (transportName == null)
            transportName = "";
        String format = text(connector.path("format"), "name");
        List<String> labels = new ArrayList<>();
        for (JsonNode label: connector.path("labels")) {
            if (label.isTextual())
                labels.add(label.asText());
        }
        boolean external = !INTERNAL_TRANSPORTS.contains(transportName);
        JsonNode config = transport.path("config");
        String endpoint = endpoint(transportName, config);
        String origin = origin(transportName, config);
        return new Entry(name, transportName, format, external, labels, endpoint, origin, span);
    }

    /** The display URI of a connector, built only from the allow-listed fields of its transport.
     * Null when the transport has no endpoint or a value cannot be parsed safely. */
    @Nullable
    public static String endpoint(String transport, JsonNode config) {
        return switch (transport) {
            case "kafka_input", "kafka_output" -> kafkaEndpoint(config);
            case "delta_table_input", "delta_table_output" -> sanitizeLocation(text(config, "uri"));
            case "s3_input" -> {
                String path = part(config, "key");
                if (path.isEmpty())
                    path = part(config, "prefix");
                yield join("s3://" + bucketName(config), path);
            }
            case "postgres_input" -> sanitizePostgresUri(text(config, "uri"));
            case "postgres_cdc_input" ->
                    join(sanitizePostgresUri(text(config, "uri")), part(config, "source_table"));
            case "postgres_output" -> join(sanitizePostgresUri(text(config, "uri")), part(config, "table"));
            case "iceberg_input", "iceberg_output" -> icebergEndpoint(config);
            case "url_input" -> sanitizeUri(text(config, "path"));
            case "file_input", "file_output" -> filePath(text(config, "path"));
            case "dynamodb_output" -> {
                String table = part(config, "table");
                if (config.has("endpoint_url"))
                    yield join(sanitizeUri(text(config, "endpoint_url")), table);
                yield join(dynamoDbOrigin(config), table);
            }
            case "redis_output" -> sanitizeUri(text(config, "connection_string"));
            case "nats_input" -> join(sanitizeUri(text(config.path("connection_config"), "server_url")),
                    part(config, "stream_name"));
            case "nats_output" -> join(sanitizeUri(text(config.path("connection_config"), "server_url")),
                    part(config, "subject"));
            case "pub_sub_input" -> join("pubsub://" + part(config, "project_id"), part(config, "subscription"));
            case "s2_input", "s2_output" -> join("s2://" + part(config, "basin"), part(config, "stream"));
            // http_input, http_output and ad_hoc_input get the data through the pipeline API.
            // Internal transports and unknown transports have no endpoint.
            default -> null;
        };
    }

    /** The origin of a connector. For an external transport, the origin is {@code scheme://authority}
     * of its endpoint, with no default port and no trailing '/'. The origin of an Iceberg REST catalog
     * also has the catalog path. An internal transport gives {@code internal:<transport>}, and a
     * pipeline API transport gives {@code api:pipeline}. Built only from the same sanitized values
     * as {@link #endpoint}. Null when the transport is unknown or a value cannot be parsed safely. */
    @Nullable
    public static String origin(String transport, JsonNode config) {
        if (INTERNAL_TRANSPORTS.contains(transport))
            return "internal:" + transport;
        if (PIPELINE_API_TRANSPORTS.contains(transport))
            return PIPELINE_API_ORIGIN;
        return switch (transport) {
            case "kafka_input", "kafka_output" -> kafkaOrigin(config);
            case "delta_table_input", "delta_table_output" -> uriOrigin(sanitizeLocation(text(config, "uri")));
            case "s3_input" -> nonEmptyOrigin("s3://", bucketName(config));
            case "postgres_input", "postgres_cdc_input", "postgres_output" ->
                    uriOrigin(sanitizePostgresUri(text(config, "uri")));
            case "iceberg_input", "iceberg_output" -> icebergOrigin(config);
            case "url_input" -> uriOrigin(sanitizeUri(text(config, "path")));
            // Relative and absolute paths are both on the disk of the pipeline.
            case "file_input", "file_output" -> text(config, "path") == null ? null : "file://";
            case "dynamodb_output" -> {
                if (config.has("endpoint_url"))
                    yield uriOrigin(sanitizeUri(text(config, "endpoint_url")));
                yield dynamoDbOrigin(config);
            }
            case "redis_output" -> uriOrigin(sanitizeUri(text(config, "connection_string")));
            case "nats_input", "nats_output" ->
                    uriOrigin(sanitizeUri(text(config.path("connection_config"), "server_url")));
            case "pub_sub_input" -> nonEmptyOrigin("pubsub://", part(config, "project_id"));
            case "s2_input", "s2_output" -> nonEmptyOrigin("s2://", part(config, "basin"));
            default -> null;
        };
    }

    /** The bucket name in lower case, because S3 bucket names are lower case. A reference keeps its text,
     * because the name of an environment variable has a case. */
    static String bucketName(JsonNode config) {
        String bucket = part(config, "bucket_name");
        return isReference(bucket) ? bucket : bucket.toLowerCase(Locale.ROOT);
    }

    /** The AWS endpoint of the region, or null when the region does not look like a region. */
    @Nullable
    static String dynamoDbOrigin(JsonNode config) {
        String region = awsRegion(config, "region");
        return region == null ? null : "https://dynamodb." + region + ".amazonaws.com";
    }

    /** {@code scheme://authority} of a sanitized URI, with no default port. The scheme postgresql
     * becomes postgres. A reference is returned as written. Null when the URI is null or has no authority. */
    @Nullable
    static String uriOrigin(@Nullable String uri) {
        if (uri == null)
            return null;
        if (isReference(uri))
            return uri;
        int schemeEnd = uri.indexOf("://");
        if (schemeEnd < 0)
            return null;
        String scheme = uri.substring(0, schemeEnd);
        if (scheme.equals("postgresql"))
            scheme = "postgres";
        String rest = uri.substring(schemeEnd + 3);
        String authority = rest.substring(0, indexOfAny(rest, "/"));
        if (authority.isEmpty())
            // All local paths, such as file:///path, have one origin.
            return scheme.equals("file") ? "file://" : null;
        return scheme + "://" + withoutDefaultPort(scheme, authority);
    }

    static String withoutDefaultPort(String scheme, String authority) {
        String port = DEFAULT_PORTS.get(scheme);
        if (port != null && authority.endsWith(":" + port))
            return authority.substring(0, authority.length() - port.length() - 1);
        return authority;
    }

    @Nullable
    static String nonEmptyOrigin(String prefix, String value) {
        return value.isEmpty() ? null : prefix + value;
    }

    /** {@code kafka://<hosts>}, with the hosts sorted, without repeats and without port 9092. */
    @Nullable
    static String kafkaOrigin(JsonNode config) {
        String servers = text(config, "bootstrap.servers");
        if (servers == null)
            return null;
        if (isReference(servers))
            return "kafka://" + servers;
        List<String> hosts = kafkaHosts(servers);
        if (hosts == null)
            return null;
        TreeSet<String> uniqueHosts = new TreeSet<>();
        for (String host: hosts) {
            if (!host.isEmpty())
                uniqueHosts.add(withoutDefaultPort("kafka", host));
        }
        return uniqueHosts.isEmpty() ? null : "kafka://" + String.join(",", uniqueHosts);
    }

    /** The sanitized hosts of a {@code bootstrap.servers} list, in order.
     * Null when a server cannot be parsed safely. */
    @Nullable
    static List<String> kafkaHosts(String servers) {
        if (servers.contains("@"))
            // A server list has no user part. A ',' in a password would split it
            // into two items, and the first part of the password would show as a host.
            return null;
        List<String> hosts = new ArrayList<>();
        for (String server: servers.split(",")) {
            String host = sanitizeAuthority(stripScheme(server.trim()), false);
            if (host == null)
                return null;
            hosts.add(host);
        }
        return hosts;
    }

    /** The origin of the table file, else the origin and path of the REST catalog,
     * else {@code <catalog_type>://<region>}. */
    @Nullable
    static String icebergOrigin(JsonNode config) {
        if (config.has("metadata_location"))
            return uriOrigin(sanitizeLocation(text(config, "metadata_location")));
        if (config.has("rest.uri")) {
            // The catalog path is part of the origin, because one host can serve many catalogs.
            String uri = sanitizeUri(text(config, "rest.uri"));
            if (uri == null || isReference(uri))
                return uri;
            String origin = uriOrigin(uri);
            if (origin == null)
                return null;
            String path = uri.substring(uri.indexOf("://") + 3);
            path = path.substring(indexOfAny(path, "/"));
            while (path.endsWith("/"))
                path = path.substring(0, path.length() - 1);
            return origin + path;
        }
        return icebergCatalog(config);
    }

    /** {@code <catalog_type>://<region>}, with an empty region when it is missing.
     * Null when the catalog type is missing or is not a valid scheme. */
    @Nullable
    static String icebergCatalog(JsonNode config) {
        String catalogType = text(config, "catalog_type");
        if (catalogType == null || !SCHEME.matcher(catalogType).matches())
            return null;
        catalogType = catalogType.toLowerCase(Locale.ROOT);
        String region = awsRegion(config, catalogType + ".region");
        return catalogType + "://" + (region == null ? "" : region);
    }

    /** A region field in lower case, or null when it is missing or does not look like a region. */
    @Nullable
    static String awsRegion(JsonNode config, String field) {
        String region = part(config, field).toLowerCase(Locale.ROOT);
        return AWS_REGION.matcher(region).matches() ? region : null;
    }

    /** {@code kafka://<hosts>/<topics>}. Null when a server cannot be parsed safely. */
    @Nullable
    static String kafkaEndpoint(JsonNode config) {
        String hosts = "";
        String servers = text(config, "bootstrap.servers");
        if (servers != null) {
            if (isReference(servers)) {
                hosts = servers;
            } else {
                List<String> list = kafkaHosts(servers);
                if (list == null)
                    return null;
                hosts = String.join(",", list);
            }
        }
        String topics = part(config, "topic");
        if (topics.isEmpty()) {
            // The legacy input field "topics" is a list of topics.
            List<String> list = new ArrayList<>();
            for (JsonNode topic: config.path("topics")) {
                if (topic.isTextual())
                    list.add(topic.asText());
            }
            topics = String.join(",", list);
        }
        return join("kafka://" + hosts, topics);
    }

    /** The sanitized {@code metadata_location}, else the sanitized {@code rest.uri} followed by
     * {@code /<table_name>}, else {@code <catalog_type>://<region>/<table_name>}. */
    @Nullable
    static String icebergEndpoint(JsonNode config) {
        if (config.has("metadata_location"))
            return sanitizeLocation(text(config, "metadata_location"));
        String table = part(config, "table_name");
        if (config.has("rest.uri"))
            return join(sanitizeUri(text(config, "rest.uri")), table);
        String catalog = icebergCatalog(config);
        // Do not use join(), because the '/' must stay when the table name is empty.
        return catalog == null ? null : catalog + "/" + table;
    }

    /** True if the whole string is a well-formed secret or environment variable reference.
     * A reference contains no secret, so its text can be shown. */
    public static boolean isReference(String value) {
        return REFERENCE.matcher(value).matches();
    }

    /** The URI as {@code scheme://host:port/path}, with no user, password, query or fragment.
     * For an Azure scheme, a user part that is a valid container name stays.
     * A reference is returned as written. Null when the value is null or is not a URI. */
    @Nullable
    public static String sanitizeUri(@Nullable String uri) {
        if (uri == null)
            return null;
        if (isReference(uri))
            return uri;
        int schemeEnd = uri.indexOf("://");
        if (schemeEnd < 0)
            return null;
        String scheme = uri.substring(0, schemeEnd);
        if (!SCHEME.matcher(scheme).matches())
            return null;
        scheme = scheme.toLowerCase(Locale.ROOT);
        String rest = uri.substring(schemeEnd + 3);
        int authorityEnd = indexOfAny(rest, "/?#");
        // A '/', '?' or '#' in a password ends the authority too early, and the rest of the
        // password is then in the path. Fail closed when an '@' is after the authority.
        if (rest.indexOf('@', authorityEnd) >= 0)
            return null;
        String authority = sanitizeAuthority(rest.substring(0, authorityEnd), AZURE_SCHEMES.contains(scheme));
        if (authority == null)
            return null;
        String path = rest.substring(authorityEnd);
        path = path.substring(0, indexOfAny(path, "?#"));
        return scheme + "://" + authority + path;
    }

    /** The authority of a URI with no user part, in lower case. With {@code keepUserName}, a user
     * part that is a valid Azure container name is kept. Null if it cannot be parsed. */
    @Nullable
    static String sanitizeAuthority(String authority, boolean keepUserName) {
        int at = authority.lastIndexOf('@');
        if (at >= 0) {
            String user = authority.substring(0, at);
            String host = authority.substring(at + 1);
            boolean isContainerName = AZURE_CONTAINER.matcher(user).matches();
            authority = keepUserName && isContainerName ? user + "@" + host : host;
        }
        if (authority.contains("?") || authority.contains("#"))
            return null;
        return authority.toLowerCase(Locale.ROOT);
    }

    /** Like {@link #sanitizeUri}, but an absolute path with no scheme gives {@code file://<path>}. */
    @Nullable
    static String sanitizeLocation(@Nullable String location) {
        if (location != null && location.startsWith("/"))
            return "file://" + location;
        return sanitizeUri(location);
    }

    /** Like {@link #sanitizeUri}, but a libpq key-value string gives {@code postgres://<host>:<port>/<dbname>}. */
    @Nullable
    static String sanitizePostgresUri(@Nullable String uri) {
        if (uri == null || isReference(uri) || uri.contains("://"))
            return sanitizeUri(uri);
        if (!uri.contains("="))
            return null;
        String host = "";
        String port = "";
        String database = "";
        Matcher matcher = LIBPQ_ITEM.matcher(uri);
        int end = 0;
        while (matcher.find()) {
            // Text between the items means that the value is not a libpq string.
            if (!uri.substring(end, matcher.start()).isBlank())
                return null;
            end = matcher.end();
            String value = unquoteLibpq(matcher.group(2));
            switch (matcher.group(1)) {
                case "host" -> host = value;
                case "port" -> port = value;
                case "dbname" -> database = value;
                default -> {}
            }
        }
        if (!uri.substring(end).isBlank())
            return null;
        String authority = port.isEmpty() ? host : host + ":" + port;
        return join("postgres://" + authority.toLowerCase(Locale.ROOT), database);
    }

    static String unquoteLibpq(String value) {
        if (value.length() >= 2 && value.startsWith("'") && value.endsWith("'"))
            return value.substring(1, value.length() - 1).replaceAll("\\\\(.)", "$1");
        return value;
    }

    /** An absolute path gives {@code file://<path>}. A relative path is returned as written. */
    @Nullable
    static String filePath(@Nullable String path) {
        if (path == null)
            return null;
        if (path.startsWith("/"))
            return "file://" + path;
        return path;
    }

    /** {@code base/path}. Null if the base is null. */
    @Nullable
    static String join(@Nullable String base, String path) {
        if (base == null)
            return null;
        if (path.isEmpty())
            return base;
        // With no authority, as in "kafka://", the path must not look like a host.
        boolean hasSeparator = base.endsWith("/") && !base.endsWith("://");
        if (hasSeparator || path.startsWith("/"))
            return base + path;
        return base + "/" + path;
    }

    /** A field that fills one part of an endpoint, such as a table name.
     * Empty when it is missing or is not a string. */
    static String part(JsonNode config, String field) {
        String value = text(config, field);
        return value == null ? "" : value;
    }

    /** A string field, or null when it is missing or is not a string. */
    @Nullable
    static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value != null && value.isTextual() ? value.asText() : null;
    }

    static String stripScheme(String server) {
        int schemeEnd = server.indexOf("://");
        return schemeEnd < 0 ? server : server.substring(schemeEnd + 3);
    }

    /** The index of the first character of {@code value} that is in {@code characters},
     * or the length of {@code value} if there is none. */
    static int indexOfAny(String value, String characters) {
        for (int i = 0; i < value.length(); i++) {
            if (characters.indexOf(value.charAt(i)) >= 0)
                return i;
        }
        return value.length();
    }
}
