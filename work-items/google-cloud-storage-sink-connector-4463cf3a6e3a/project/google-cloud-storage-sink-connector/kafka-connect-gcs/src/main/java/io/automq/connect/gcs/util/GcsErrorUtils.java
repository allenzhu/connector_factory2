package io.automq.connect.gcs.util;

import com.google.cloud.BaseServiceException;
import java.net.UnknownHostException;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;

public class GcsErrorUtils {
    protected static boolean isRetriableException(Throwable exception) {
        if (exception == null) {
            return false;
        }
        for (Throwable cause : ExceptionUtils.getThrowableList((Throwable)exception)) {
            if (cause instanceof BaseServiceException && ((BaseServiceException)cause).isRetryable()) {
                return true;
            }
            if (!(cause instanceof UnknownHostException)) continue;
            return true;
        }
        return false;
    }

    public static void throwConnectException(Throwable t) throws ConnectException {
        if (t instanceof ConnectException) {
            throw (ConnectException)t;
        }
        if (GcsErrorUtils.isRetriableException(t)) {
            throw new RetriableException(t.getMessage(), t);
        }
        throw new ConnectException(t.getMessage(), t);
    }
}

