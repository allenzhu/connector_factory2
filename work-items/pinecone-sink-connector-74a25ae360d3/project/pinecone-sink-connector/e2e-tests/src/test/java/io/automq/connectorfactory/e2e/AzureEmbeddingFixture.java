package io.automq.connectorfactory.e2e;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

final class AzureEmbeddingFixture implements AutoCloseable {
    static final String DEPLOYMENT = "fixture";
    static final String API_KEY = "synthetic-azure-key";
    static final List<Float> EMBEDDING = List.of(0.125f, -0.25f);

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String EMBEDDINGS_PATH =
            "/openai/deployments/" + DEPLOYMENT + "/embeddings";

    private final Path pineconeTrustDirectory;
    private final List<Call> calls = new CopyOnWriteArrayList<>();
    private HttpsServer server;

    AzureEmbeddingFixture(Path pineconeTrustDirectory) {
        this.pineconeTrustDirectory = pineconeTrustDirectory;
    }

    void start() throws Exception {
        // Share the test server certificate so both local endpoints use one worker truststore.
        char[] keyPassword = "fixture-key-password".toCharArray();
        KeyStore serverKeys = KeyStore.getInstance("PKCS12");
        try (var source =
                Files.newInputStream(pineconeTrustDirectory.resolve("fixture-server.p12"))) {
            serverKeys.load(source, keyPassword);
        }
        KeyManagerFactory keyManager =
                KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManager.init(serverKeys, keyPassword);
        SSLContext tls = SSLContext.getInstance("TLS");
        tls.init(keyManager.getKeyManagers(), null, null);

        server = HttpsServer.create(new InetSocketAddress(0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(tls));
        server.createContext(EMBEDDINGS_PATH, this::embed);
        server.start();
    }

    int port() {
        return server.getAddress().getPort();
    }

    String endpoint() {
        return "https://" + PineconeFixture.HOST + ":" + port();
    }

    List<Call> calls() {
        return List.copyOf(calls);
    }

    @Override
    public void close() {
        if (server != null) {
            server.stop(0);
        }
    }

    private void embed(HttpExchange exchange) throws IOException {
        Instant receivedAt = Instant.now();
        String path = exchange.getRequestURI().getPath();
        String apiVersion = apiVersion(exchange.getRequestURI().getRawQuery());
        boolean authenticated = API_KEY.equals(exchange.getRequestHeaders().getFirst("api-key"));
        List<String> input = List.of();
        int status = 500;
        try (exchange) {
            if (!EMBEDDINGS_PATH.equals(path)) {
                status = 404;
                error(exchange, status, "UnknownDeployment", "Unexpected local fixture path");
                return;
            }
            if (!"POST".equals(exchange.getRequestMethod())) {
                status = 405;
                exchange.getResponseHeaders().set("Allow", "POST");
                error(exchange, status, "MethodNotAllowed", "Expected POST");
                return;
            }
            if (!authenticated) {
                status = 401;
                error(exchange, status, "Unauthorized", "Fixture API key did not match");
                return;
            }

            try {
                input = readInputs(exchange);
            } catch (JsonProcessingException invalid) {
                status = 400;
                error(exchange, status, "InvalidInput", "Expected a JSON request");
                return;
            }
            if (apiVersion.isBlank() || input.isEmpty()) {
                status = 400;
                error(
                        exchange,
                        status,
                        "InvalidInput",
                        "Expected api-version and an array of input strings");
                return;
            }

            List<Map<String, Object>> data = new ArrayList<>();
            for (int index = 0; index < input.size(); index++) {
                data.add(Map.of("object", "embedding", "index", index, "embedding", EMBEDDING));
            }
            status = 200;
            respond(
                    exchange,
                    status,
                    Map.of(
                            "object",
                            "list",
                            "model",
                            "fixture-embedding",
                            "data",
                            data,
                            "usage",
                            Map.of("prompt_tokens", input.size(), "total_tokens", input.size())));
        } finally {
            calls.add(
                    new Call(
                            receivedAt,
                            Instant.now(),
                            path,
                            apiVersion,
                            authenticated,
                            input,
                            status));
        }
    }

    private static List<String> readInputs(HttpExchange exchange) throws IOException {
        JsonNode payload = JSON.readTree(exchange.getRequestBody());
        if (payload == null || !payload.path("input").isArray()) {
            return List.of();
        }
        List<String> inputs = new ArrayList<>();
        for (JsonNode value : payload.path("input")) {
            if (!value.isTextual()) {
                return List.of();
            }
            inputs.add(value.textValue());
        }
        return List.copyOf(inputs);
    }

    private static String apiVersion(String query) {
        if (query != null) {
            for (String parameter : query.split("&")) {
                if (parameter.startsWith("api-version=")) {
                    return URLDecoder.decode(parameter.substring("api-version=".length()), UTF_8);
                }
            }
        }
        return "";
    }

    private static void error(HttpExchange exchange, int status, String code, String message)
            throws IOException {
        respond(exchange, status, Map.of("error", Map.of("code", code, "message", message)));
    }

    private static void respond(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] data = JSON.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, data.length);
        try (var response = exchange.getResponseBody()) {
            response.write(data);
        }
    }

    record Call(
            Instant receivedAt,
            Instant completedAt,
            String path,
            String apiVersion,
            boolean authenticated,
            List<String> input,
            int status) {}
}
