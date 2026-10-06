package io.automq.connect.jms.core.source;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;

import javax.jms.BytesMessage;
import javax.jms.JMSException;

class RecordConverterTest {
    @Test
    void readsPartialBytesMessageChunksWithoutOverwritingEarlierData() throws Exception {
        byte[] expected = "partial-jms-body".getBytes(StandardCharsets.UTF_8);
        BytesMessage message = bytesMessage(expected, expected.length, 3);

        byte[] actual = RecordConverter.readBytesMessageBody(message, "ID:partial");

        assertArrayEquals(expected, actual);
    }

    @Test
    void rejectsNegativeBytesMessageBodyLength() {
        BytesMessage message = bytesMessage(new byte[0], -1, 1);

        assertThrows(
                JMSException.class,
                () -> RecordConverter.readBytesMessageBody(message, "ID:negative"));
    }

    private static BytesMessage bytesMessage(byte[] body, long declaredLength, int maxChunkSize) {
        int[] offset = {0};
        return (BytesMessage)
                Proxy.newProxyInstance(
                        RecordConverterTest.class.getClassLoader(),
                        new Class<?>[]{BytesMessage.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("getBodyLength")) {
                                return declaredLength;
                            }
                            if (method.getName().equals("readBytes") && args.length == 2) {
                                if (offset[0] == body.length) {
                                    return -1;
                                }
                                byte[] target = (byte[]) args[0];
                                int requested = (Integer) args[1];
                                int count =
                                        Math.min(
                                                Math.min(requested, maxChunkSize),
                                                body.length - offset[0]);
                                System.arraycopy(body, offset[0], target, 0, count);
                                offset[0] += count;
                                return count;
                            }
                            if (method.getName().equals("toString")) {
                                return "PartialBytesMessage";
                            }
                            throw new UnsupportedOperationException(method.toString());
                        });
    }
}
