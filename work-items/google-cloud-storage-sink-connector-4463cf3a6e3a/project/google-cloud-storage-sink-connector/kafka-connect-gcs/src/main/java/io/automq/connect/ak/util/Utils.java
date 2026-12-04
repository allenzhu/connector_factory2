package io.automq.connect.ak.util;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Utils {
    private static final Logger log = LoggerFactory.getLogger(Utils.class);

    public static boolean isBlank(String str) {
        return str == null || str.trim().isEmpty();
    }

    public static <T> String join(T[] strs, String separator) {
        return Utils.join(Arrays.asList(strs), separator);
    }

    public static <T> String join(Collection<T> collection, String separator) {
        Objects.requireNonNull(collection);
        return Utils.mkString(collection.stream(), "", "", separator);
    }

    public static <T> String mkString(Stream<T> stream, String begin, String end, String separator) {
        Objects.requireNonNull(stream);
        StringBuilder sb = new StringBuilder();
        sb.append(begin);
        Iterator iter = stream.iterator();
        while (iter.hasNext()) {
            sb.append(iter.next());
            if (!iter.hasNext()) continue;
            sb.append(separator);
        }
        sb.append(end);
        return sb.toString();
    }

    public static void closeQuietly(AutoCloseable closeable, String name, AtomicReference<Throwable> firstException) {
        if (closeable != null) {
            try {
                closeable.close();
            }
            catch (Throwable t) {
                firstException.compareAndSet(null, t);
                log.error("Failed to close {} with type {}", name, closeable.getClass().getName(), t);
            }
        }
    }

    public static byte[] toArray(ByteBuffer buffer) {
        return Utils.toArray(buffer, 0, buffer.remaining());
    }

    public static byte[] toArray(ByteBuffer buffer, int offset, int size) {
        byte[] dest = new byte[size];
        if (buffer.hasArray()) {
            System.arraycopy(buffer.array(), buffer.position() + buffer.arrayOffset() + offset, dest, 0, size);
        } else {
            int pos = buffer.position();
            buffer.position(pos + offset);
            buffer.get(dest);
            buffer.position(pos);
        }
        return dest;
    }

    public static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        }
        catch (InterruptedException var3) {
            Thread.currentThread().interrupt();
        }
    }
}
