package fixture;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Set;
import java.util.concurrent.Executors;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

/**
 * Local Redshift TLS frontend. The PostgreSQL backend authenticates and executes every SQL
 * statement.
 */
public final class Gateway {
    private static final Set<String> ALLOWED =
        Set.of(
            "user",
            "database",
            "DateStyle",
            "TimeZone",
            "client_encoding",
            "extra_float_digits",
            "application_name");

    public static void main(String[] args) throws Exception {
        KeyStore keys = KeyStore.getInstance("PKCS12");
        char[] password = Files.readString(Path.of("/tls/pin")).toCharArray();
        try (var input = Files.newInputStream(Path.of("/tls/key.p12"))) {
            keys.load(input, password);
        }
        var factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        factory.init(keys, password);
        var context = SSLContext.getInstance("TLS");
        context.init(factory.getKeyManagers(), null, null);
        var executor = Executors.newCachedThreadPool();
        try (var server = new ServerSocket(5439, 20, java.net.InetAddress.getLoopbackAddress())) {
            System.out.println("Gateway ready");
            while (true) {
                Socket raw = server.accept();
                executor.execute(() -> handle(raw, context.getSocketFactory()));
            }
        } finally {
            executor.shutdownNow();
        }
    }

    private static void handle(Socket raw, SSLSocketFactory factory) {
        try (raw) {
            var input = new DataInputStream(raw.getInputStream());
            int first = input.read();
            if (first < 0) {
                return; // TCP reachability probe
            }
            if (first != 0
                || input.readUnsignedShort() != 0
                || input.read() != 8
                || input.readInt() != 80877103) {
                System.out.println("Non-TLS connection probe closed before JDBC startup");
                return;
            }
            raw.getOutputStream().write('S');
            try (var tls = (SSLSocket) factory.createSocket(raw, "localhost", 5439, true);
                var db = new Socket("pg", 5432)) {
                tls.setUseClientMode(false);
                tls.startHandshake();
                adaptStartup(
                    new DataInputStream(tls.getInputStream()),
                    new DataOutputStream(db.getOutputStream()));
                Thread replies = new Thread(() -> relay(db, tls));
                replies.start();
                requests(tls, db);
                replies.join();
            }
        } catch (Exception failure) {
            failure.printStackTrace(System.err);
        }
    }

    private static void adaptStartup(DataInputStream source, DataOutputStream target)
        throws IOException {
        int length = source.readInt();
        if (length < 8 || length > 10000 || source.readInt() != 196608) {
            throw new IOException("Expected PostgreSQL startup packet");
        }
        var message = new ByteArrayOutputStream();
        var fields =
            new String(source.readNBytes(length - 8), StandardCharsets.UTF_8).split("\\x00");
        for (int i = 0; i + 1 < fields.length; i += 2) {
            if (ALLOWED.contains(fields[i])) {
                message.write(fields[i].getBytes(StandardCharsets.UTF_8));
                message.write(0);
                message.write(fields[i + 1].getBytes(StandardCharsets.UTF_8));
                message.write(0);
            } else {
                System.out.println("Ignoring startup extension " + fields[i]);
            }
        }
        target.writeInt(9 + message.size());
        target.writeInt(196608);
        message.writeTo(target);
        target.writeByte(0);
        target.flush();
    }

    // Adapt the driver's legacy getColumns/getTables queries only. Do not rewrite writes or
    // privileges.
    private static byte[] adaptQuery(int kind, byte[] body) throws IOException {
        if (kind != 'P' && kind != 'Q') {
            return body;
        }
        int start = 0;
        if (kind == 'P') {
            while (body[start++] != 0) {
                // Skip prepared statement name.
            }
        }
        int end = start;
        while (body[end] != 0) {
            end++;
        }
        String sql = new String(body, start, end - start, StandardCharsets.UTF_8);
        if (sql.contains("pg_get_late_binding_view_cols()")
            && sql.contains("AS TABLE_CAT")
            && sql.contains("schemaname LIKE 'public'")
            && sql.contains("tablename LIKE 'events'")) {
            System.out.println("Resolving JDBC columns via local_catalog");
            sql =
                "SELECT * FROM local_catalog WHERE table_schem='public' AND table_name='events'"
                    + " ORDER BY ordinal_position";
        } else if (sql.contains("FROM pg_catalog.pg_namespace n, pg_catalog.pg_class c")
            && sql.contains("AS TABLE_TYPE")) {
            sql =
                sql.replace("AND TABLE_SCHEM LIKE", "AND n.nspname LIKE")
                    .replace("AND TABLE_NAME LIKE", "AND c.relname LIKE");
        } else {
            return body;
        }
        var translated = new ByteArrayOutputStream();
        translated.write(body, 0, start);
        translated.write(sql.getBytes(StandardCharsets.UTF_8));
        translated.write(body, end, body.length - end);
        return translated.toByteArray();
    }

    private static void requests(Socket source, Socket target) throws IOException {
        var input = new DataInputStream(source.getInputStream());
        var output = new DataOutputStream(target.getOutputStream());
        int kind;
        while ((kind = input.read()) >= 0) {
            int size = input.readInt();
            if (size < 4 || size > 16 * 1024 * 1024) {
                throw new IOException("Invalid PostgreSQL message length");
            }
            var body = adaptQuery(kind, input.readNBytes(size - 4));
            output.writeByte(kind);
            output.writeInt(body.length + 4);
            output.write(body);
            output.flush();
        }
        target.shutdownOutput();
    }

    private static void relay(Socket source, Socket target) {
        try (source;
            target) {
            source.getInputStream().transferTo(target.getOutputStream());
        } catch (SocketException closed) {
            if (!source.isClosed() && !target.isClosed()) {
                closed.printStackTrace(System.err);
            }
        } catch (IOException failure) {
            failure.printStackTrace(System.err);
        }
    }
}
