package io.automq.connect.http.writer;

import org.apache.http.HttpEntity;
import org.apache.http.client.methods.CloseableHttpResponse;

import java.io.BufferedReader;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

import javax.annotation.Nullable;

class WriterUtil {
    static final String NO_CONTENT_MSG = "Response with no content";

    WriterUtil() {
    }

    static boolean isSuccess(int status) {
        return status > 199 && status < 300;
    }

    static String getResponseContentAsString(CloseableHttpResponse httpResponse)
            throws IOException {
        HttpEntity entity = httpResponse.getEntity();
        return entity == null ? NO_CONTENT_MSG : WriterUtil.handleStream(entity.getContent());
    }

    private static String handleStream(@Nullable InputStream stream) throws IOException {
        StringBuilder stringBuilder = new StringBuilder();
        if (stream != null) {
            try (BufferedReader in =
                         new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8));) {
                String inputLine;
                while ((inputLine = in.readLine()) != null) {
                    stringBuilder.append(inputLine);
                }
            } catch (EOFException e) {
                stringBuilder.append(NO_CONTENT_MSG);
            }
        }
        return stringBuilder.toString();
    }
}
