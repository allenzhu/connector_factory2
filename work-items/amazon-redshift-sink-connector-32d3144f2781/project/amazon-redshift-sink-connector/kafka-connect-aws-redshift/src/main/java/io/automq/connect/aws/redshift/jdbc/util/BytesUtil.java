package io.automq.connect.aws.redshift.jdbc.util;

public class BytesUtil {
    private static final char[] hexCode = "0123456789ABCDEF".toCharArray();

    public static String toHex(byte[] data) {
        StringBuilder r = new StringBuilder(data.length * 2);

        for (byte b : data) {
            r.append(hexCode[b >> 4 & 15]);
            r.append(hexCode[b & 15]);
        }

        return r.toString();
    }
}
