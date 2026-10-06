package io.automq.connect.http.writer;

import java.io.ByteArrayOutputStream;
import java.io.UnsupportedEncodingException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Set;

public final class UriUtils {
    private static final Set<Character> SUB_DELIMITERS =
            Set.of('!', '$', '&', '\'', '(', ')', '*', '+', ',', ';', '=');
    private static final Set<Character> OTHER_RESERVED = Set.of('-', '.', '_', '~');
    private static final Charset UTF_8 = StandardCharsets.UTF_8;

    private UriUtils() {
    }

    static String encodePathComponent(String source) throws UnsupportedEncodingException {
        if (source == null || source.isEmpty()) {
            return source;
        }
        byte[] bytes = source.getBytes(UTF_8);
        boolean original = true;
        for (byte b : bytes) {
            if (UriUtils.isAllowed(b)) continue;
            original = false;
            break;
        }
        if (original) {
            return source;
        }
        ByteArrayOutputStream encodedPathByteStream = new ByteArrayOutputStream(bytes.length);
        for (byte b : bytes) {
            if (UriUtils.isAllowed(b)) {
                encodedPathByteStream.write(b);
                continue;
            }
            encodedPathByteStream.write(37);
            char hex1 = Character.toUpperCase(Character.forDigit(b >> 4 & 0xF, 16));
            char hex2 = Character.toUpperCase(Character.forDigit(b & 0xF, 16));
            encodedPathByteStream.write(hex1);
            encodedPathByteStream.write(hex2);
        }
        return encodedPathByteStream.toString(UTF_8.name());
    }

    private static boolean isAllowed(int c) {
        return UriUtils.isPchar(c) || 47 == c;
    }

    private static boolean isPchar(int c) {
        return UriUtils.isUnreserved(c) || UriUtils.isSubDelimiter(c) || 58 == c || 64 == c;
    }

    private static boolean isUnreserved(int c) {
        return Character.isAlphabetic(c)
                || Character.isDigit(c)
                || OTHER_RESERVED.contains(Character.valueOf((char) c));
    }

    private static boolean isSubDelimiter(int c) {
        return SUB_DELIMITERS.contains(Character.valueOf((char) c));
    }
}
