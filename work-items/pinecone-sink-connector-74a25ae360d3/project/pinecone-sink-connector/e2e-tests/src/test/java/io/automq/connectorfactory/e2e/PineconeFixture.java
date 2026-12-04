package io.automq.connectorfactory.e2e;

import static java.nio.charset.StandardCharsets.US_ASCII;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.pinecone.proto.UpsertRequest;
import io.pinecone.proto.UpsertResponse;
import io.pinecone.proto.Vector;
import io.pinecone.proto.VectorServiceGrpc;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

final class PineconeFixture implements AutoCloseable {
    static final String API_KEY = "synthetic-key";
    static final String TRUST_STORE_PASSWORD = "changeit";
    static final String HOST = "host.testcontainers.internal";

    private static final Metadata.Key<String> API_KEY_HEADER =
            Metadata.Key.of("api-key", Metadata.ASCII_STRING_MARSHALLER);
    private static final Context.Key<Boolean> AUTHENTICATED = Context.key("fixture-authenticated");
    private static final String SERVER_KEY_ALIAS = "pinecone-fixture";
    private static final String SERVER_KEY_PASSWORD = "fixture-key-password";

    private final Path directory;
    private final Map<String, Namespace> namespaces = new HashMap<>();
    private long sequence;
    private Server server;

    PineconeFixture(Path directory) {
        this.directory = directory;
    }

    void start() throws Exception {
        Files.createDirectories(directory);
        Path keyStorePath = directory.resolve("fixture-server.p12");
        createServerKey(keyStorePath);

        char[] keyPassword = SERVER_KEY_PASSWORD.toCharArray();
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        try (var input = Files.newInputStream(keyStorePath)) {
            keyStore.load(input, keyPassword);
        }
        Certificate certificate = keyStore.getCertificate(SERVER_KEY_ALIAS);
        PrivateKey privateKey = (PrivateKey) keyStore.getKey(SERVER_KEY_ALIAS, keyPassword);

        KeyStore clientTrust = KeyStore.getInstance("JKS");
        clientTrust.load(null);
        clientTrust.setCertificateEntry(SERVER_KEY_ALIAS, certificate);
        try (var output = Files.newOutputStream(trustStore())) {
            clientTrust.store(output, TRUST_STORE_PASSWORD.toCharArray());
        }

        byte[] certPem = toPem("CERTIFICATE", certificate.getEncoded());
        byte[] keyPem = toPem("PRIVATE KEY", privateKey.getEncoded());
        server =
                NettyServerBuilder.forPort(0)
                        .useTransportSecurity(
                                new ByteArrayInputStream(certPem), new ByteArrayInputStream(keyPem))
                        .intercept(new CheckApiKey())
                        .addService(new VectorService())
                        .build()
                        .start();
    }

    private void createServerKey(Path keyStorePath) throws IOException, InterruptedException {
        Path log = directory.resolve("keytool.log");
        Process process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "keytool")
                                        .toString(),
                                "-genkeypair",
                                "-noprompt",
                                "-alias",
                                SERVER_KEY_ALIAS,
                                "-keystore",
                                keyStorePath.toString(),
                                "-storetype",
                                "PKCS12",
                                "-storepass",
                                SERVER_KEY_PASSWORD,
                                "-keypass",
                                SERVER_KEY_PASSWORD,
                                "-keyalg",
                                "RSA",
                                "-keysize",
                                "2048",
                                "-validity",
                                "2",
                                "-dname",
                                "CN=" + HOST,
                                "-ext",
                                "SAN=dns:" + HOST,
                                "-ext",
                                "EKU=serverAuth")
                        .redirectErrorStream(true)
                        .redirectOutput(log.toFile())
                        .start();
        try {
            if (!process.waitFor(30, TimeUnit.SECONDS)) {
                throw new IOException(
                        "Timed out generating the local Pinecone fixture certificate");
            }
            if (process.exitValue() != 0) {
                throw new IOException(
                        "Could not generate the fixture certificate: " + Files.readString(log));
            }
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
            }
        }
    }

    private static byte[] toPem(String type, byte[] value) {
        String base64 = Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(value);
        return ("-----BEGIN " + type + "-----\n" + base64 + "\n-----END " + type + "-----\n")
                .getBytes(US_ASCII);
    }

    int port() {
        return server.getPort();
    }

    String endpoint() {
        return HOST + ":" + port();
    }

    Path trustStore() {
        return directory.resolve("fixture-trust.jks");
    }

    synchronized List<Call> calls(String namespace) {
        return namespace(namespace).calls.stream()
                .sorted(Comparator.comparingLong(Call::sequence))
                .toList();
    }

    synchronized Map<String, Vector> vectors(String namespace) {
        return Map.copyOf(namespace(namespace).vectors);
    }

    synchronized void delay(String namespace, Duration delay) {
        if (delay.isNegative()) {
            throw new IllegalArgumentException("Fixture delay must be non-negative");
        }
        namespace(namespace).delay = delay;
    }

    synchronized void failNext(String namespace, int count) {
        if (count < 0) {
            throw new IllegalArgumentException("Fixture failure count must be non-negative");
        }
        namespace(namespace).remainingFailures = count;
    }

    private Namespace namespace(String name) {
        return namespaces.computeIfAbsent(name, ignored -> new Namespace());
    }

    @Override
    public void close() {
        if (server == null) {
            return;
        }
        server.shutdownNow();
        try {
            if (!server.awaitTermination(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("The Pinecone test server did not terminate");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Interrupted while stopping the Pinecone test server", interrupted);
        }
    }

    record Call(
            long sequence,
            Instant receivedAt,
            Instant completedAt,
            Status.Code status,
            boolean authenticated,
            UpsertRequest request) {}

    private static final class Namespace {
        final List<Call> calls = new ArrayList<>();
        final Map<String, Vector> vectors = new LinkedHashMap<>();
        Duration delay = Duration.ZERO;
        int remainingFailures;
    }

    private static final class CheckApiKey implements ServerInterceptor {
        @Override
        public <Request, Response> ServerCall.Listener<Request> interceptCall(
                ServerCall<Request, Response> call,
                Metadata headers,
                ServerCallHandler<Request, Response> handler) {
            Context context =
                    Context.current()
                            .withValue(AUTHENTICATED, API_KEY.equals(headers.get(API_KEY_HEADER)));
            return Contexts.interceptCall(context, call, headers, handler);
        }
    }

    private final class VectorService extends VectorServiceGrpc.VectorServiceImplBase {
        @Override
        public void upsert(UpsertRequest request, StreamObserver<UpsertResponse> observer) {
            Instant receivedAt = Instant.now();
            boolean authenticated = Boolean.TRUE.equals(AUTHENTICATED.get());
            Duration delay;
            Status status = Status.OK;
            long callSequence;
            synchronized (PineconeFixture.this) {
                Namespace state = namespace(request.getNamespace());
                callSequence = ++sequence;
                delay = state.delay;
                if (!authenticated) {
                    status =
                            Status.UNAUTHENTICATED.withDescription("Fixture API key did not match");
                } else if (state.remainingFailures > 0) {
                    state.remainingFailures--;
                    status = Status.UNAVAILABLE.withDescription("Injected Pinecone outage");
                }
            }

            if (authenticated) {
                try {
                    TimeUnit.NANOSECONDS.sleep(delay.toNanos());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    status = Status.CANCELLED.withDescription("Fixture server interrupted");
                }
                if (Context.current().isCancelled()) {
                    status = Status.CANCELLED.withDescription("Client cancelled the fixture call");
                }
            }

            synchronized (PineconeFixture.this) {
                Namespace state = namespace(request.getNamespace());
                if (status.isOk()) {
                    for (Vector vector : request.getVectorsList()) {
                        state.vectors.put(vector.getId(), vector);
                    }
                }
                state.calls.add(
                        new Call(
                                callSequence,
                                receivedAt,
                                Instant.now(),
                                status.getCode(),
                                authenticated,
                                request));
            }
            if (status.isOk()) {
                observer.onNext(
                        UpsertResponse.newBuilder()
                                .setUpsertedCount(request.getVectorsCount())
                                .build());
                observer.onCompleted();
            } else {
                observer.onError(status.asRuntimeException());
            }
        }
    }
}
