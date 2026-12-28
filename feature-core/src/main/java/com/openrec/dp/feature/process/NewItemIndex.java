package com.openrec.dp.feature.process;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.Base64;
import java.util.Properties;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import com.openrec.dp.feature.FeatureJson;

/** Shared by Spark partitions and Flink subtasks. Fail the task on an unacknowledged write. */
public final class NewItemIndex implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(NewItemIndex.class.getName());
    private final HttpClient client;
    private final String authorization;
    private final String index;

    /** Capture driver settings before the job is distributed to other machines. */
    public static Properties settings(Properties job) {
        Properties settings = new Properties();
        settings.setProperty("url", job.getProperty("es.url", "https://elasticsearch:9200"));
        settings.setProperty("prefix", job.getProperty("recall.elasticsearch.index-prefix", "openrec-recall"));
        settings.setProperty("user", job.getProperty("es.user", "elastic"));
        settings.setProperty("password",
            job.getProperty("es.password", System.getenv().getOrDefault("OPENREC_ES_PASSWORD", "")));
        settings.setProperty("ca", job.getProperty("es.ca.base64", System.getenv().getOrDefault("OPENREC_ES_CA", "")));
        return settings;
    }

    public NewItemIndex(Properties settings) {
        String password = settings.getProperty("password");
        if (password.isBlank()) {
            throw new IllegalArgumentException("Item projection needs OPENREC_ES_PASSWORD or es.password");
        }
        String url = settings.getProperty("url");
        if (!"https".equals(URI.create(url).getScheme())) {
            throw new IllegalArgumentException("Expected https es.url");
        }
        index = url + "/" + settings.getProperty("prefix") + NewItemProjection.SUFFIX;
        String credentials = settings.getProperty("user") + ":" + password;
        authorization = "Basic " + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
        HttpClient.Builder builder = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3));
        String ca = settings.getProperty("ca");
        if (!ca.isBlank()) {
            builder.sslContext(trust(ca));
        }
        client = builder.build();
    }

    private static SSLContext trust(String encoded) {
        try {
            KeyStore keys = KeyStore.getInstance(KeyStore.getDefaultType());
            keys.load(null, null);
            var input = new ByteArrayInputStream(Base64.getDecoder().decode(encoded));
            keys.setCertificateEntry("root", CertificateFactory.getInstance("X.509").generateCertificate(input));
            TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trust.init(keys);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, trust.getTrustManagers(), null);
            return context;
        } catch (GeneralSecurityException | IOException error) {
            throw new IllegalArgumentException("Invalid Elasticsearch CA", error);
        }
    }

    /** Check once when the stream starts, before any partition can auto-create an untyped index. */
    public void prepare() {
        if (request("", null) == 404) {
            request("", NewItemProjection.MAPPING);
        }
    }

    public boolean write(NewItemProjection mutation) {
        long start = System.nanoTime();
        int status = request("/_doc/" + mutation.id() + "?version_type=external_gte&version=" + mutation.version(),
            FeatureJson.toJson(mutation.source()));
        LOG.log(System.Logger.Level.DEBUG, "New item projection status={0} write_ms={1}", status,
            (System.nanoTime() - start) / 1000000);
        return status != 409;
    }

    private int request(String path, String body) {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(index + path)).timeout(Duration.ofSeconds(8))
            .header("Authorization", authorization);
        HttpRequest request = body == null ? builder.HEAD().build()
            : builder.header("Content-Type", "application/json").PUT(HttpRequest.BodyPublishers.ofString(body)).build();
        for (int attempt = 0;; attempt++) {
            try {
                if (attempt > 0) {
                    Thread.sleep(100L * attempt);
                }
                HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
                int code = response.statusCode();
                if (code == 200 || code == 201 || (body == null && code == 404)
                    || (code == 400 && path.isEmpty() && response.body().contains("resource_already_exists_exception"))
                    || (code == 409 && response.body().contains("version_conflict_engine_exception"))) {
                    return code;
                }
                if (code != 429 && code < 500) {
                    throw new IllegalStateException("New item index rejected request, HTTP " + code);
                }
                throw new IOException("HTTP " + code);
            } catch (IOException error) {
                LOG.log(System.Logger.Level.WARNING, "New item index write attempt failed", error);
                if (attempt >= 2) {
                    throw new IllegalStateException("New item projection failed", error);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("New item projection interrupted", interrupted);
            }
        }
    }

    @Override
    public void close() {
        client.close();
    }
}
