package org.dbsp.sqlCompiler.compiler.frontend.connectors;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.dbsp.sqlCompiler.compiler.TestUtil;
import org.dbsp.util.Properties;
import org.dbsp.util.Utilities;
import org.junit.Assert;
import org.junit.Test;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Function;

/** Tests for the connector endpoints of the data lineage. */
public class ConnectorLineageTests {
    static final ObjectMapper MAPPER = Utilities.deterministicObjectMapper();

    static JsonNode json(String text) {
        try {
            return MAPPER.readTree(text);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    static void assertEndpoint(@Nullable String expected, String transport, String config) {
        Assert.assertEquals(config, expected, ConnectorLineage.endpoint(transport, json(config)));
    }

    static void assertOrigin(@Nullable String expected, String transport, String config) {
        Assert.assertEquals(config, expected, ConnectorLineage.origin(transport, json(config)));
    }

    @Test
    public void kafka() {
        assertEndpoint("kafka://b1.example.com:9092,b2.example.com/orders", "kafka_input", """
                {"bootstrap.servers": "PLAINTEXT://B1.example.com:9092, b2.example.com", "topic": "orders",
                 "sasl.password": "pa55w0rd"}""");
        assertEndpoint("kafka://b1.example.com/a,b", "kafka_input", """
                {"bootstrap.servers": "b1.example.com", "topics": ["a", "b"]}""");
        assertEndpoint("kafka://${env:BROKERS}/orders", "kafka_output", """
                {"bootstrap.servers": "${env:BROKERS}", "topic": "orders"}""");
    }

    @Test
    public void delta() {
        assertEndpoint("s3://lake/sales/orders", "delta_table_input", """
                {"uri": "s3://lake/sales/orders", "aws_secret_access_key": "pa55w0rd"}""");
        assertEndpoint("file:///data/orders", "delta_table_output", """
                {"uri": "/data/orders"}""");
        // Fail closed when the value has no scheme and is not an absolute path, or is not a string.
        assertEndpoint(null, "delta_table_input", """
                {"uri": "data/orders"}""");
        assertEndpoint(null, "delta_table_input", """
                {"uri": 5}""");
    }

    @Test
    public void urlAndFile() {
        assertEndpoint("https://files.example.com/data/x.csv", "url_input", """
                {"path": "https://files.example.com/data/x.csv"}""");
        assertEndpoint("file:///data/in.csv", "file_input", """
                {"path": "/data/in.csv"}""");
        assertEndpoint("data/out.csv", "file_output", """
                {"path": "data/out.csv"}""");
    }

    static void assertSanitized(@Nullable String expected, String uri) {
        Assert.assertEquals(uri, expected, ConnectorLineage.sanitizeUri(uri));
    }

    @Test
    public void sanitizeUriKeepsHostPortAndPath() {
        assertSanitized("redis://cache.example.com:6380", "redis://cache.example.com:6380");
        assertSanitized("https://files.example.com/", "https://files.example.com/");
        // The scheme and the host become lower case. The path keeps its case.
        assertSanitized("https://files.example.com/Data/X.csv", "HTTPS://Files.Example.COM/Data/X.csv");
        assertSanitized("http://[::1]:8080/x", "http://[::1]:8080/x");
        assertSanitized("http://[fe80::1]:80/x", "http://u:p@[FE80::1]:80/x");
        assertSanitized("https://münchen.example.com/straße", "https://user:pässwörd@münchen.example.com/straße");
        assertSanitized("postgresql://h1:5432,h2:5433/db", "postgresql://u:p@h1:5432,h2:5433/db");
        // A reference in the path is a literal and is kept.
        assertSanitized("s3://bucket/${env:PREFIX}/x", "s3://bucket/${env:PREFIX}/x");
    }

    @Test
    public void sanitizeUriRemovesCredentials() {
        assertSanitized("https://h/x", "https://alice@h/x");
        assertSanitized("https://h/x", "https://:pa55w0rd@h/x");
        assertSanitized("https://h/x", "https://alice:pa55w0rd@h/x");
        assertSanitized("https://h/x", "https://alice:pa%40ss@h/x");
        // The last '@' ends the user part.
        assertSanitized("https://h/x", "https://alice:pa@ss@h/x");
        assertSanitized("https://h", "https://alice:pa:ss@h");
        assertSanitized("https://h/x", "https://h/x?password=pa55w0rd&user=alice");
        assertSanitized("https://h/x", "https://h/x#pa55w0rd");
        assertSanitized("https://h/x", "https://h/x?a=1#b?c=2");
        assertSanitized("https://h", "https://h?password=pa55w0rd");
        assertSanitized("https://h", "https://h#pa55w0rd");
        // A reference in the user part is dropped too.
        assertSanitized("https://h/x", "https://${env:USER}:${env:PASSWORD}@h/x");
    }

    @Test
    public void sanitizeUriFailsClosed() {
        for (String uri: new String[] {
                "", " ", "://h/x", "1http://h/x", "ht tp://h/x", " https://u:p@h/x", "h/x",
                "alice:pa55w0rd@h/x", "mailto:alice@example.com",
                // An '@' after the authority makes the user part ambiguous.
                "https://h/x/@y", "https://h/x?u=@y", "https://h#@y",
                "https://u:pa/ss@h", "https://u:pa?ss@h", "https://u:pa#ss@h",
                // Malformed references are not shown.
                "${env:}", "${env:1X}", "${env:X Y}", "${ENV:X}", "${secret:vault:a/b}",
                "${secret:kubernetes:A/b}", "${secret:kubernetes:a}", "${secret:kubernetes:a/b/c}",
                "${env:X}${env:Y}", "x${env:X}", "${env:X}x" })
            assertSanitized(null, uri);
        Assert.assertNull(ConnectorLineage.sanitizeUri(null));
    }

    @Test
    public void sanitizeUriKeepsReferences() {
        for (String uri: new String[] {
                "${env:X}", "${env:_x1}", "${secret:kubernetes:a/b}", "${secret:kubernetes:crm-db/uri-2}" })
            assertSanitized(uri, uri);
    }

    @Test
    public void sanitizeUriAzure() {
        for (String scheme: new String[] { "abfs", "abfss", "wasb", "wasbs", "ABFSS" }) {
            String lower = scheme.toLowerCase();
            assertSanitized(lower + "://container@account.example.com/p",
                    scheme + "://container@account.example.com/p");
            assertSanitized(lower + "://account.example.com/p",
                    scheme + "://container:key@account.example.com/p");
            assertSanitized(lower + "://account.example.com/p",
                    scheme + "://container:@account.example.com/p");
        }
        // A key with a '/' makes the user part ambiguous.
        assertSanitized(null, "abfss://container:k/ey@account.example.com/p");
        // Only a valid container name stays. A key or a token in the user part is removed.
        for (String user: new String[] { "abc+def==", "AccountKey", "sv=2024&sig=x", "ab", "a".repeat(64),
                "-container", "container-", "con--tainer", "con_tainer", "con.tainer", "%41bc" })
            assertSanitized("abfss://account.example.com/p", "abfss://" + user + "@account.example.com/p");
        for (String user: new String[] { "abc", "a".repeat(63), "my-container-1", "$root", "$logs", "$web" })
            assertSanitized("abfss://" + user + "@account.example.com/p", "abfss://" + user + "@account.example.com/p");
        // Only the Azure schemes keep the user part.
        for (String scheme: new String[] { "s3", "gs", "https", "az", "adl" })
            assertSanitized(scheme + "://account.example.com/p", scheme + "://container@account.example.com/p");
    }

    @Test
    public void sanitizeUriLongValue() {
        String path = "/a".repeat(100_000);
        assertSanitized("https://h" + path, "https://u:" + "p".repeat(100_000) + "@h" + path
                + "?q=" + "s".repeat(100_000));
    }

    @Test
    public void kafkaDirtyInputs() {
        // Credentials in a server item, with and without a scheme, give no endpoint.
        // A ',' in the password would split it into two server items.
        assertEndpoint(null, "kafka_input", """
                {"bootstrap.servers": "alice:pa55w0rd@b1:9092,SASL_SSL://bob:pa55w0rd@B2:9092", "topic": "t"}""");
        assertEndpoint(null, "kafka_output", """
                {"bootstrap.servers": "alice:pa,55w0rd@b1:9092", "topic": "t"}""");
        assertEndpoint(null, "kafka_output", """
                {"bootstrap.servers": "b0:9092,SASL_SSL://alice:pa55,w0rd@b1:9092", "topic": "t"}""");
        assertEndpoint("kafka://[::1]:9092/t", "kafka_input", """
                {"bootstrap.servers": "[::1]:9092", "topic": "t"}""");
        // A query or fragment in a server item gives no endpoint.
        assertEndpoint(null, "kafka_input", """
                {"bootstrap.servers": "b1:9092?password=pa55w0rd", "topic": "t"}""");
        assertEndpoint(null, "kafka_input", """
                {"bootstrap.servers": "b1:9092,b2:9092#pa55w0rd", "topic": "t"}""");
        // The topic field has priority over the legacy topics list. Topics that are not strings are skipped.
        assertEndpoint("kafka://b1/t", "kafka_input", """
                {"bootstrap.servers": "b1", "topic": "t", "topics": ["a"]}""");
        assertEndpoint("kafka://b1/a,c", "kafka_input", """
                {"bootstrap.servers": "b1", "topics": ["a", 5, null, "c"]}""");
        assertEndpoint("kafka://b1", "kafka_output", """
                {"bootstrap.servers": "b1", "topics": "a"}""");
        // A malformed reference is not a reference.
        assertEndpoint("kafka://${env:brokers x}/t", "kafka_input", """
                {"bootstrap.servers": "${env:BROKERS X}", "topic": "t"}""");
        // SASL fields are never read.
        assertEndpoint("kafka://b1/t", "kafka_output", """
                {"bootstrap.servers": "b1", "topic": "t", "sasl.username": "alice", "sasl.password": "pa55w0rd",
                 "ssl.key.password": "pa55w0rd", "sasl.oauthbearer.client.secret": "pa55w0rd"}""");
    }

    @Test
    public void missingFirstPartIsNotReadAsAHost() {
        // With no servers, bucket or project, the next part must not look like a host.
        assertEndpoint("kafka:///orders", "kafka_input", """
                {"topic": "orders"}""");
        assertEndpoint("kafka:///orders", "kafka_input", """
                {"bootstrap.servers": 5, "topic": "orders"}""");
        assertEndpoint("s3:///data/x.csv", "s3_input", """
                {"key": "data/x.csv"}""");
        assertEndpoint("pubsub:///sub", "pub_sub_input", """
                {"subscription": "sub"}""");
        assertEndpoint("s2:///stream", "s2_input", """
                {"stream": "stream"}""");
        // No region and no endpoint_url: the origin is null, so the endpoint is null too.
        assertEndpoint(null, "dynamodb_output", """
                {"table": "orders"}""");
        assertEndpoint("kafka://", "kafka_input", "{}");
        assertEndpoint("s3://", "s3_input", "{}");
    }

    @Test
    public void nonStringValues() {
        for (String value: new String[] { "5", "null", "true", "[\"postgres://h/db\"]", "{\"uri\": \"postgres://h/db\"}" }) {
            assertEndpoint(null, "postgres_input", "{\"uri\": " + value + "}");
            assertEndpoint(null, "delta_table_output", "{\"uri\": " + value + "}");
            assertEndpoint(null, "url_input", "{\"path\": " + value + "}");
            assertEndpoint(null, "file_input", "{\"path\": " + value + "}");
            assertEndpoint(null, "redis_output", "{\"connection_string\": " + value + "}");
            assertEndpoint(null, "iceberg_input", "{\"metadata_location\": " + value + "}");
            assertEndpoint(null, "iceberg_input", "{\"catalog_type\": " + value + ", \"table_name\": \"t\"}");
            assertEndpoint(null, "dynamodb_output", "{\"endpoint_url\": " + value + ", \"table\": \"t\"}");
            assertEndpoint(null, "nats_input",
                    "{\"connection_config\": {\"server_url\": " + value + "}, \"stream_name\": \"s\"}");
            // A part that is not a string is empty.
            assertEndpoint("s3://b", "s3_input", "{\"bucket_name\": \"b\", \"key\": " + value + "}");
            assertEndpoint("postgres://h/db", "postgres_output",
                    "{\"uri\": \"postgres://h/db\", \"table\": " + value + "}");
        }
        // The config itself is not an object.
        for (String config: new String[] { "null", "5", "\"postgres://h/db\"", "[]" })
            for (String transport: new String[] { "postgres_input", "kafka_input", "url_input", "nats_output" })
                assertEndpoint(transport.equals("kafka_input") ? "kafka://" : null, transport, config);
    }

    @Test
    public void nats() {
        assertEndpoint("nats://nats.example.com:4222/orders", "nats_input", """
                {"connection_config": {"server_url": "nats://alice:pa55w0rd@NATS.example.com:4222",
                  "auth": {"user_and_password": {"user": "alice", "password": "pa55w0rd"}, "jwt": "j", "nkey": "k",
                           "credentials": {"FromString": "pa55w0rd"}}},
                 "stream_name": "orders", "consumer_config": {"name": "pa55w0rd"}}""");
        assertEndpoint("${env:NATS_URL}/orders.created", "nats_output", """
                {"connection_config": {"server_url": "${env:NATS_URL}"}, "subject": "orders.created"}""");
        assertEndpoint(null, "nats_output", """
                {"subject": "orders.created"}""");
        assertEndpoint("nats://h", "nats_output", """
                {"connection_config": {"server_url": "nats://h"}, "subject": 5}""");
        // The endpoint of a NATS input has the stream name. The endpoint of a NATS output has the subject.
        assertEndpoint("nats://h/s", "nats_input", """
                {"connection_config": {"server_url": "nats://h"}, "stream_name": "s", "subject": "x"}""");
        assertEndpoint("nats://h/x", "nats_output", """
                {"connection_config": {"server_url": "nats://h"}, "stream_name": "s", "subject": "x"}""");
    }

    @Test
    public void postgresDirtyInputs() {
        assertEndpoint("postgres://db.example.com/sales", "postgres_input", """
                {"uri": "postgres://db.example.com/sales?user=alice&password=pa55w0rd&sslkey=/k"}""");
        assertEndpoint("postgresql://[2001:db8::1]:5432/sales", "postgres_input", """
                {"uri": "postgresql://alice:pa55w0rd@[2001:db8::1]:5432/sales"}""");
        assertEndpoint("${secret:kubernetes:pg/uri}/report", "postgres_output", """
                {"uri": "${secret:kubernetes:pg/uri}", "table": "report"}""");
        // A password with a '/' makes the URI ambiguous.
        assertEndpoint(null, "postgres_cdc_input", """
                {"uri": "postgres://alice:pa/55w0rd@db.example.com/sales", "source_table": "t"}""");
        assertEndpoint(null, "postgres_input", """
                {"uri": ""}""");
        assertEndpoint(null, "postgres_input", """
                {"uri": "db.example.com:5432/sales"}""");
        assertEndpoint(null, "postgres_input", "{}");
    }

    @Test
    public void postgresKeyValueStrings() {
        assertEndpoint("postgres://db.example.com:5433/sales", "postgres_input", """
                {"uri": "  host = DB.example.com   port=5433\\tpassword=pa55w0rd dbname=sales  "}""");
        // Quoted values, with escaped quotes and backslashes.
        assertEndpoint("postgres://my host/my db", "postgres_input", """
                {"uri": "host='my host' password='pa \\\\'55\\\\\\\\ w0rd' dbname='my db'"}""");
        assertEndpoint("postgres://db.example.com", "postgres_input", """
                {"uri": "host=db.example.com password="}""");
        // libpq reads "h;" as the host name.
        assertEndpoint("postgres://h;", "postgres_input", """
                {"uri": "host=h; password=x"}""");
        assertEndpoint("postgres://", "postgres_input", """
                {"uri": "password=pa55w0rd"}""");
        assertEndpoint("postgres://db.example.com/sales/public.t", "postgres_cdc_input", """
                {"uri": "host=db.example.com user=alice password=pa55w0rd dbname=sales", "source_table": "public.t"}""");
        // Text that is not a libpq string gives no endpoint.
        for (String uri: new String[] {
                "host=h password=pa 55", "pa55w0rd host=h", "host=h password='pa55w0rd",
                // After a quote with no end, the rest of the password must not show as a host.
                "host=h password='pa55 host=w0rd",
                "=h", "pa55w0rd" })
            assertEndpoint(null, "postgres_input", "{\"uri\": " + MAPPER.valueToTree(uri) + "}");
    }

    @Test
    public void icebergDirtyInputs() {
        assertEndpoint("glue:///ns.t", "iceberg_input", """
                {"catalog_type": "GLUE", "table_name": "ns.t"}""");
        assertEndpoint("glue://eu-west-1/ns.t", "iceberg_input", """
                {"catalog_type": "glue", "glue.region": "eu-west-1", "table_name": "ns.t"}""");
        assertEndpoint("rest:///", "iceberg_output", """
                {"catalog_type": "rest"}""");
        assertEndpoint(null, "iceberg_input", """
                {"catalog_type": "rest://u:p@h", "table_name": "t"}""");
        assertEndpoint(null, "iceberg_input", """
                {"table_name": "t"}""");
        assertEndpoint("https://catalog.example.com/api/ns.t", "iceberg_output", """
                {"rest.uri": "https://alice:pa55w0rd@catalog.example.com/api?token=t0ken", "table_name": "ns.t",
                 "rest.credential": "alice:pa55w0rd", "s3.secret-access-key": "pa55w0rd"}""");
        assertEndpoint("file:///warehouse/t/metadata/v1.json", "iceberg_input", """
                {"metadata_location": "/warehouse/t/metadata/v1.json", "rest.uri": "https://h"}""");
        // metadata_location has priority, even when it cannot be parsed.
        assertEndpoint(null, "iceberg_input", """
                {"metadata_location": "warehouse/v1.json", "rest.uri": "https://h", "table_name": "t"}""");
    }

    @Test
    public void filePaths() {
        assertEndpoint("", "file_output", """
                {"path": ""}""");
        assertEndpoint(null, "file_input", "{}");
        assertEndpoint("file:///var/data/${env:X}", "file_output", """
                {"path": "/var/data/${env:X}"}""");
    }

    @Test
    public void otherTransportsIgnoreSecretFields() {
        assertEndpoint("s3://b/k", "s3_input", """
                {"bucket_name": "b", "key": "k", "prefix": "p", "aws_access_key_id": "AKIA", "aws_secret_access_key": "pa55w0rd"}""");
        assertEndpoint("s3://b/p", "s3_input", """
                {"bucket_name": "b", "key": "", "prefix": "p"}""");
        assertEndpoint("pubsub://p/s", "pub_sub_input", """
                {"project_id": "p", "subscription": "s", "credentials": "{\\"private_key\\": \\"pa55w0rd\\"}"}""");
        assertEndpoint("s2://b/s", "s2_output", """
                {"basin": "b", "stream": "s", "auth_token": "pa55w0rd"}""");
        assertEndpoint("https://dynamodb.eu-west-1.amazonaws.com/t", "dynamodb_output", """
                {"table": "t", "region": "eu-west-1", "aws_secret_access_key": "pa55w0rd"}""");
        assertEndpoint("http://localhost:8000/t", "dynamodb_output", """
                {"table": "t", "endpoint_url": "http://alice:pa55w0rd@localhost:8000/?x=1"}""");
        assertEndpoint("redis://cache.example.com:6379/0", "redis_output", """
                {"connection_string": "redis://alice:pa55w0rd@cache.example.com:6379/0?password=pa55w0rd"}""");
        assertEndpoint("${secret:kubernetes:redis/url}", "redis_output", """
                {"connection_string": "${secret:kubernetes:redis/url}"}""");
        assertEndpoint("s3://lake/t", "delta_table_input", """
                {"uri": "s3://lake/t", "aws_secret_access_key": "pa55w0rd", "azure_storage_account_key": "pa55w0rd"}""");
        assertEndpoint("${env:DELTA_URI}", "delta_table_input", """
                {"uri": "${env:DELTA_URI}"}""");
    }

    @Test
    public void endpointIsNullForTransportsWithNoEndpoint() {
        for (String transport: new String[] {
                "http_input", "http_output", "ad_hoc_input", "clock_input", "empty_input", "null_output", "",
                "KAFKA_INPUT", "kafka", "url_output", "adhoc", "datagen", "nexmark", "clock", "empty", "null", "unknown" })
            assertEndpoint(null, transport, "{\"path\": \"https://h\", \"uri\": \"https://h\"}");
    }

    // ---- Origins ----

    @Test
    public void originOfEachTransport() {
        assertOrigin("kafka://b1.example.com,b2.example.com:9093", "kafka_input", """
                {"bootstrap.servers": "b2.example.com:9093,PLAINTEXT://B1.example.com:9092", "topic": "t"}""");
        assertOrigin("s3://lake", "delta_table_input", """
                {"uri": "s3://lake/sales/orders"}""");
        assertOrigin("abfss://lake@account.dfs.core.windows.net", "delta_table_output", """
                {"uri": "abfss://lake@account.dfs.core.windows.net/t"}""");
        assertOrigin("s3://my-bucket", "s3_input", """
                {"bucket_name": "My-Bucket", "key": "data/x.csv"}""");
        assertOrigin("postgres://db.example.com", "postgres_input", """
                {"uri": "postgres://alice:pa55w0rd@db.example.com:5432/sales"}""");
        assertOrigin("postgres://db.example.com:5433", "postgres_cdc_input", """
                {"uri": "host=db.example.com port=5433 dbname=sales", "source_table": "t"}""");
        assertOrigin("postgres://db.example.com", "postgres_output", """
                {"uri": "postgresql://db.example.com/sales", "table": "t"}""");
        assertOrigin("s3://warehouse", "iceberg_input", """
                {"metadata_location": "s3://warehouse/db/t/metadata/1.json"}""");
        assertOrigin("https://catalog.example.com:8181/api/catalog", "iceberg_output", """
                {"rest.uri": "https://catalog.example.com:8181/api/catalog/", "table_name": "db.t"}""");
        assertOrigin("glue://eu-west-1", "iceberg_input", """
                {"catalog_type": "glue", "glue.region": "EU-WEST-1", "table_name": "db.t"}""");
        assertOrigin("s3tables://us-east-2", "iceberg_input", """
                {"catalog_type": "s3tables", "s3tables.region": "us-east-2", "table_name": "db.t"}""");
        assertOrigin("https://prices.example.com:8443", "url_input", """
                {"path": "https://prices.example.com:8443/x.csv"}""");
        assertOrigin("file://", "file_input", """
                {"path": "/data/x.csv"}""");
        assertOrigin("https://dynamodb.eu-west-1.amazonaws.com", "dynamodb_output", """
                {"table": "t", "region": "eu-west-1"}""");
        assertOrigin("http://localhost:8000", "dynamodb_output", """
                {"table": "t", "endpoint_url": "http://localhost:8000/"}""");
        assertOrigin("redis://cache.example.com", "redis_output", """
                {"connection_string": "redis://cache.example.com:6379/0"}""");
        assertOrigin("nats://nats.example.com", "nats_input", """
                {"connection_config": {"server_url": "nats://nats.example.com:4222"}, "stream_name": "s"}""");
        assertOrigin("nats://nats.example.com:4223", "nats_output", """
                {"connection_config": {"server_url": "nats://nats.example.com:4223"}, "subject": "s"}""");
        assertOrigin("pubsub://p", "pub_sub_input", """
                {"project_id": "p", "subscription": "s"}""");
        assertOrigin("s2://b", "s2_output", """
                {"basin": "b", "stream": "s"}""");
    }

    @Test
    public void originOfTransportsWithNoEndpoint() {
        for (String transport: new String[] { "http_input", "http_output", "ad_hoc_input" })
            assertOrigin("api:pipeline", transport, "{}");
        for (String transport: ConnectorLineage.INTERNAL_TRANSPORTS)
            assertOrigin("internal:" + transport, transport, "{}");
        for (String transport: new String[] { "", "KAFKA_INPUT", "url_output", "adhoc_input" })
            assertOrigin(null, transport, "{\"path\": \"https://h\", \"uri\": \"https://h\"}");
    }

    @Test
    public void originRemovesDefaultPortsOnly() {
        assertOrigin("https://h", "url_input", "{\"path\": \"https://h:443/x\"}");
        assertOrigin("http://h", "url_input", "{\"path\": \"http://h:80/x\"}");
        // The default port of another scheme stays.
        assertOrigin("http://h:443", "url_input", "{\"path\": \"http://h:443/x\"}");
        assertOrigin("https://h:4430", "url_input", "{\"path\": \"https://h:4430/x\"}");
        assertOrigin("kafka://[::1]", "kafka_input", "{\"bootstrap.servers\": \"[::1]:9092\"}");
        assertOrigin("kafka://[::9092]", "kafka_input", "{\"bootstrap.servers\": \"[::9092]\"}");
        assertOrigin("rediss://h", "redis_output", "{\"connection_string\": \"rediss://h:6379\"}");
    }

    @Test
    public void originIsTheSameForEquivalentKafkaServers() {
        String expected = "kafka://a.example.com,b.example.com";
        for (String servers: new String[] {
                "a.example.com,b.example.com", "b.example.com, a.example.com",
                "B.EXAMPLE.COM:9092,SSL://a.example.com", "a.example.com,b.example.com,a.example.com:9092" })
            assertOrigin(expected, "kafka_output", "{\"bootstrap.servers\": \"" + servers + "\", \"topic\": \"t\"}");
        assertOrigin("kafka://a.example.com", "kafka_input", "{\"bootstrap.servers\": \"a.example.com,,\"}");
    }

    @Test
    public void originKeepsReferences() {
        assertOrigin("kafka://${env:BROKERS}", "kafka_input", """
                {"bootstrap.servers": "${env:BROKERS}", "topic": "t"}""");
        assertOrigin("${secret:kubernetes:pg/uri}", "postgres_input", """
                {"uri": "${secret:kubernetes:pg/uri}"}""");
        assertOrigin("${env:REST}", "iceberg_input", """
                {"rest.uri": "${env:REST}", "table_name": "t"}""");
        assertOrigin("s3://${env:BUCKET}", "s3_input", """
                {"bucket_name": "${env:BUCKET}"}""");
    }

    @Test
    public void originIsLocalFilesForAllPaths() {
        assertOrigin("file://", "file_output", "{\"path\": \"out/x.csv\"}");
        assertOrigin("file://", "delta_table_input", "{\"uri\": \"/data/orders\"}");
        assertOrigin("file://", "delta_table_input", "{\"uri\": \"file:///data/orders\"}");
        assertOrigin("file://", "iceberg_input", "{\"metadata_location\": \"/w/m.json\"}");
    }

    @Test
    public void originIsNullWhenTheSystemIsNotKnown() {
        assertOrigin(null, "kafka_input", "{\"topic\": \"t\"}");
        assertOrigin(null, "kafka_input", "{\"bootstrap.servers\": \" , \"}");
        assertOrigin(null, "kafka_input", "{\"bootstrap.servers\": \"alice:pa55w0rd@b1\"}");
        assertOrigin(null, "s3_input", "{\"key\": \"k\"}");
        assertOrigin(null, "pub_sub_input", "{\"subscription\": \"s\"}");
        assertOrigin(null, "s2_input", "{\"basin\": 5}");
        assertOrigin(null, "dynamodb_output", "{\"table\": \"t\"}");
        assertOrigin(null, "dynamodb_output", "{\"region\": \"eu west\"}");
        assertOrigin(null, "file_input", "{}");
        assertOrigin(null, "delta_table_input", "{\"uri\": \"data/orders\"}");
        assertOrigin(null, "url_input", "{\"path\": \"https:///x\"}");
        assertOrigin(null, "iceberg_input", "{\"catalog_type\": \"no type\"}");
        // A region that is not a region name is left out, not copied.
        assertOrigin("glue://", "iceberg_input", "{\"catalog_type\": \"glue\", \"glue.region\": \"a b\"}");
        assertOrigin("rest://", "iceberg_input", "{\"catalog_type\": \"rest\"}");
    }

    static ConnectorLineage.Entry entry(String connector, int position) {
        return ConnectorLineage.extractEntry(json(connector), position, null);
    }

    @Test
    public void entryFields() {
        ConnectorLineage.Entry entry = entry("""
                {"name": "orders", "labels": ["a", 5, "b"], "format": {"name": "json"},
                 "transport": {"name": "url_input", "config": {"path": "https://u:p@h/x"}}}""", 3);
        Assert.assertEquals(new ConnectorLineage.Entry("orders", "url_input", "json", true,
                List.of("a", "b"), "https://h/x", "https://h", null), entry);
    }

    @Test
    public void entryDefaults() {
        // No name, transport, format or labels.
        Assert.assertEquals(new ConnectorLineage.Entry("unnamed-2", "", null, true, List.of(), null, null, null),
                entry("{}", 2));
        // Fields with the wrong type.
        Assert.assertEquals(new ConnectorLineage.Entry("unnamed-0", "", null, true, List.of(), null, null, null),
                entry("""
                        {"name": 5, "labels": "a", "format": "json", "transport": "kafka_input"}""", 0));
        Assert.assertEquals(new ConnectorLineage.Entry("unnamed-1", "", null, true, List.of(), null, null, null),
                entry("""
                        {"name": null, "format": {"name": 5}, "transport": {"name": ["kafka_input"]}}""", 1));
    }

    @Test
    public void endpointUsesCheckedRegionAndLowerCaseBucket() {
        assertEndpoint("https://dynamodb.eu-west-1.amazonaws.com/orders", "dynamodb_output", """
                {"table": "orders", "region": "EU-West-1"}""");
        // A region that fails the check gives no endpoint, as it gives no origin.
        assertEndpoint(null, "dynamodb_output", """
                {"table": "orders", "region": "eu west"}""");
        assertEndpoint("s3://my-bucket/data/x.csv", "s3_input", """
                {"bucket_name": "My-Bucket", "key": "data/x.csv"}""");
        // A reference keeps its text, so its case is not changed.
        assertEndpoint("s3://${env:BUCKET}/k", "s3_input", """
                {"bucket_name": "${env:BUCKET}", "key": "k"}""");
    }

    /** Transports where the endpoint does not start with the origin, and why. */
    static final Map<String, String> ORIGIN_IS_NOT_ENDPOINT_PREFIX = Map.of(
            "kafka_input", "origin has sorted hosts with no repeats and no port 9092",
            "kafka_output", "origin has sorted hosts with no repeats and no port 9092",
            "postgres_cdc_input", "origin changes the scheme postgresql to postgres",
            "file_input", "origin is file:// for a relative path, which has no scheme in the endpoint",
            "file_output", "origin is file:// for a relative path, which has no scheme in the endpoint");

    static void assertEndpointStartsWithOrigin(String transport, @Nullable String endpoint, @Nullable String origin) {
        if (endpoint == null || origin == null || !origin.contains("://")
                || ORIGIN_IS_NOT_ENDPOINT_PREFIX.containsKey(transport))
            return;
        Assert.assertTrue(transport + ": " + endpoint + " does not start with " + origin,
                endpoint.startsWith(origin));
    }

    @Test
    public void endpointStartsWithOrigin() throws Exception {
        String resource = TestUtil.readStringFromResourceFile("lineage-all-connectors-connectors.json");
        int checked = 0;
        for (JsonNode table: json(resource)) {
            for (JsonNode connector: table) {
                assertEndpointStartsWithOrigin(connector.get("transport").asText(),
                        ConnectorLineage.text(connector, "endpoint"), ConnectorLineage.text(connector, "origin"));
                checked++;
            }
        }
        Assert.assertTrue(checked > 0);
        // Spellings that the all-connectors program does not have.
        String[][] cases = {
                {"s3_input", "{\"bucket_name\": \"My-Bucket\", \"key\": \"k\"}"},
                {"s3_input", "{\"bucket_name\": \"${env:BUCKET}\", \"prefix\": \"p/\"}"},
                {"dynamodb_output", "{\"table\": \"t\", \"region\": \"EU-West-1\"}"},
                {"dynamodb_output", "{\"table\": \"t\", \"region\": \"eu west\"}"},
                {"dynamodb_output", "{\"table\": \"t\", \"endpoint_url\": \"http://H:8000/x\"}"},
        };
        for (String[] item: cases) {
            JsonNode config = json(item[1]);
            assertEndpointStartsWithOrigin(item[0],
                    ConnectorLineage.endpoint(item[0], config), ConnectorLineage.origin(item[0], config));
        }
    }

    @Test
    public void entryExternal() {
        for (String transport: new String[] {
                "datagen", "nexmark", "clock_input", "empty_input", "null_output" })
            Assert.assertFalse(transport, entry("{\"transport\": {\"name\": \"" + transport + "\"}}", 0).external());
        // HTTP and ad hoc data come from outside the pipeline, through its API.
        // The old names clock, empty and null are not transports, so they are unknown.
        for (String transport: new String[] {
                "http_input", "http_output", "ad_hoc_input", "unknown", "Datagen", "clock", "empty", "null" }) {
            ConnectorLineage.Entry entry = entry("{\"transport\": {\"name\": \"" + transport + "\"}}", 0);
            Assert.assertTrue(transport, entry.external());
            Assert.assertNull(transport, entry.endpoint());
        }
    }

    static List<ConnectorLineage.Entry> extract(@Nullable String connectors) {
        ObjectNode properties = MAPPER.createObjectNode();
        if (connectors != null)
            properties.put("connectors", connectors);
        return ConnectorLineage.extract(Properties.fromJson(properties));
    }

    @Test
    public void extractList() {
        List<ConnectorLineage.Entry> entries = extract("""
                [{"transport": {"name": "datagen"}}, {"name": "b", "transport": {"name": "http_input"}}]""");
        Assert.assertEquals(List.of("unnamed-0", "b"), entries.stream().map(ConnectorLineage.Entry::name).toList());
        // The value has no source position, so there are no spans.
        Assert.assertNull(entries.get(0).span());
    }

    @Test
    public void extractNothing() {
        Assert.assertEquals(List.of(), ConnectorLineage.extract(null));
        Assert.assertEquals(List.of(), extract(null));
        for (String connectors: new String[] { "", "[", "{}", "\"x\"", "5", "null", "[]" })
            Assert.assertEquals(connectors, List.of(), extract(connectors));
    }

    // ---- Property test that checks that a secret is never in an endpoint ----

    /** A transport, and a config that holds a secret in one place. */
    record SecretTemplate(String name, String transport, Function<String, String> config) {}

    static String quoted(String value) {
        return MAPPER.valueToTree(value).toString();
    }

    /** A libpq quoted value. */
    static String libpqQuoted(String value) {
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'";
    }

    static final List<SecretTemplate> SECRET_TEMPLATES = List.of(
            new SecretTemplate("url password", "url_input",
                    s -> "{\"path\": " + quoted("https://alice:" + s + "@files.example.com:8443/x.csv") + "}"),
            new SecretTemplate("url user", "url_input",
                    s -> "{\"path\": " + quoted("https://" + s + "@files.example.com/x.csv") + "}"),
            new SecretTemplate("url query", "url_input",
                    s -> "{\"path\": " + quoted("https://files.example.com/x.csv?a=1&password=" + s) + "}"),
            new SecretTemplate("url fragment", "url_input",
                    s -> "{\"path\": " + quoted("https://files.example.com/x.csv#" + s) + "}"),
            new SecretTemplate("delta password", "delta_table_input",
                    s -> "{\"uri\": " + quoted("s3://alice:" + s + "@lake/orders")
                            + ", \"aws_secret_access_key\": " + quoted(s) + "}"),
            new SecretTemplate("azure key", "delta_table_output",
                    s -> "{\"uri\": " + quoted("abfss://container:" + s + "@account.dfs.core.windows.net/t") + "}"),
            new SecretTemplate("postgres password", "postgres_input",
                    s -> "{\"uri\": " + quoted("postgres://alice:" + s + "@db.example.com:5432/sales") + "}"),
            new SecretTemplate("postgres query", "postgres_cdc_input",
                    s -> "{\"uri\": " + quoted("postgres://db.example.com/sales?password=" + s)
                            + ", \"source_table\": \"t\"}"),
            new SecretTemplate("libpq password", "postgres_output",
                    s -> "{\"uri\": " + quoted("host=db.example.com password=" + libpqQuoted(s) + " dbname=sales")
                            + ", \"table\": \"t\"}"),
            new SecretTemplate("redis password", "redis_output",
                    s -> "{\"connection_string\": " + quoted("redis://:" + s + "@cache.example.com:6379/0") + "}"),
            new SecretTemplate("nats password", "nats_input",
                    s -> "{\"connection_config\": {\"server_url\": " + quoted("nats://u:" + s + "@nats.example.com:4222")
                            + ", \"auth\": {\"token\": " + quoted(s) + "}}, \"stream_name\": \"s\"}"),
            new SecretTemplate("nats output password", "nats_output",
                    s -> "{\"connection_config\": {\"server_url\": " + quoted("nats://u:" + s + "@nats.example.com")
                            + "}, \"subject\": \"s\"}"),
            new SecretTemplate("iceberg rest", "iceberg_input",
                    s -> "{\"rest.uri\": " + quoted("https://u:" + s + "@catalog.example.com/api")
                            + ", \"rest.token\": " + quoted(s) + ", \"table_name\": \"t\"}"),
            new SecretTemplate("iceberg metadata", "iceberg_output",
                    s -> "{\"metadata_location\": " + quoted("s3://u:" + s + "@warehouse/m.json") + "}"),
            new SecretTemplate("dynamodb endpoint", "dynamodb_output",
                    s -> "{\"endpoint_url\": " + quoted("http://u:" + s + "@localhost:8000")
                            + ", \"table\": \"t\", \"aws_secret_access_key\": " + quoted(s) + "}"),
            new SecretTemplate("kafka sasl", "kafka_input",
                    s -> "{\"bootstrap.servers\": \"SASL_SSL://b1.example.com:9093\", \"topic\": \"t\""
                            + ", \"sasl.password\": " + quoted(s) + "}"),
            new SecretTemplate("other fields", "s3_input",
                    s -> "{\"bucket_name\": \"b\", \"key\": \"k\", \"aws_secret_access_key\": " + quoted(s) + "}"),
            new SecretTemplate("pubsub credentials", "pub_sub_input",
                    s -> "{\"project_id\": \"p\", \"subscription\": \"s\", \"credentials\": " + quoted(s) + "}"),
            new SecretTemplate("glue keys", "iceberg_input",
                    s -> "{\"catalog_type\": \"glue\", \"glue.region\": \"eu-west-1\", \"table_name\": \"t\""
                            + ", \"glue.secret-access-key\": " + quoted(s) + ", \"glue.session-token\": " + quoted(s) + "}"),
            new SecretTemplate("s2 token", "s2_input",
                    s -> "{\"basin\": \"b\", \"stream\": \"s\", \"auth_token\": " + quoted(s) + "}"));

    /** Characters that can confuse a URI or libpq parser, and some that are not ASCII. */
    static final String SECRET_CHARACTERS = "aZ09/?#@:%&=;,+ !$'\"\\[]{}()~*^|<>`-_.\t\né密\uD83D\uDE00";
    /** A marker that is not in any template, repeated in each secret, so that any part of a leak shows. */
    static final String MARKER = "Qx";

    static String randomSecret(Random random) {
        StringBuilder result = new StringBuilder(MARKER);
        int segments = random.nextInt(10) == 0 ? 300 : 1 + random.nextInt(5);
        for (int i = 0; i < segments; i++) {
            int length = random.nextInt(4);
            for (int j = 0; j < length; j++) {
                int index = random.nextInt(SECRET_CHARACTERS.length());
                char c = SECRET_CHARACTERS.charAt(index);
                // Do not split a surrogate pair.
                if (Character.isSurrogate(c)) {
                    result.append("\uD83D\uDE00");
                    continue;
                }
                result.append(c);
            }
            result.append(MARKER);
        }
        return result.toString();
    }

    @Test
    public void secretIsNeverInEndpointOrOrigin() {
        for (SecretTemplate template: SECRET_TEMPLATES)
            Assert.assertFalse(template.name, template.config.apply("").toLowerCase().contains(MARKER.toLowerCase()));
        Random random = new Random(20261221);
        for (int i = 0; i < 20_000; i++) {
            String secret = randomSecret(random);
            SecretTemplate template = SECRET_TEMPLATES.get(i % SECRET_TEMPLATES.size());
            String config = template.config.apply(secret);
            for (String value: new String[] {
                    ConnectorLineage.endpoint(template.transport, json(config)),
                    ConnectorLineage.origin(template.transport, json(config)) }) {
                if (value != null)
                    Assert.assertFalse(template.name + ": " + config + " gives " + value,
                            value.toLowerCase().contains(MARKER.toLowerCase()));
            }
        }
    }

    @Test
    public void secretTemplatesHaveAnEndpoint() {
        // A template that always gives null would make the property test useless.
        for (SecretTemplate template: SECRET_TEMPLATES)
            Assert.assertNotNull(template.name, ConnectorLineage.endpoint(template.transport,
                    json(template.config.apply("pa55w0rd"))));
    }
}
