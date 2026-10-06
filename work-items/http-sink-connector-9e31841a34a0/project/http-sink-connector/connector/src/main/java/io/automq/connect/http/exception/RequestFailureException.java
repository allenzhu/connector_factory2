package io.automq.connect.http.exception;

import org.apache.kafka.connect.errors.ConnectException;

public class RequestFailureException extends ConnectException {
    private final Integer status;
    private final String reasonPhrase;
    private final String payloadString;
    private final String formattedUrl;
    private final String responseContent;
    private final Exception exception;
    private String message;
    private Boolean showPayload;

    public RequestFailureException(
            Integer status,
            String reasonPhrase,
            String payloadString,
            String formattedUrl,
            String responseContent,
            Exception exception,
            String message,
            Boolean showPayload) {
        super(
                String.format(
                        "HTTP Response code: %d, Reason phrase: %s, Url: %s, Exception: %s, Error"
                                + " message: %s",
                        status, reasonPhrase, formattedUrl, exception, message));
        this.status = status;
        this.reasonPhrase = reasonPhrase;
        this.payloadString = payloadString;
        this.formattedUrl = formattedUrl;
        this.responseContent = responseContent;
        this.exception = exception;
        this.message = message;
        this.showPayload = showPayload;
    }

    public String toString() {
        StringBuilder builder = new StringBuilder();
        builder.append("Error while processing HTTP request with ");
        builder.append("Url : ").append(this.formattedUrl).append(", ");
        if (this.status != null && this.reasonPhrase != null) {
            builder.append("Status code : ").append(this.status).append(", ");
            builder.append("Reason Phrase : ").append(this.reasonPhrase).append(", ");
        }
        if (this.message != null) {
            builder.append("Error Message : ").append(this.message).append(", ");
        }
        if (this.exception != null) {
            builder.append("Exception : ").append(this.exception);
        }
        return builder.toString();
    }

    public Exception exception() {
        return this.exception;
    }

    public void message(String message) {
        this.message = message;
    }

    public Integer statusCode() {
        return this.status;
    }

    public String responseContent() {
        return this.responseContent;
    }

    public String reasonPhrase() {
        return this.reasonPhrase;
    }

    public String payload() {
        return this.payloadString;
    }

    public Boolean showPayload() {
        return this.showPayload;
    }

    public String url() {
        return this.formattedUrl;
    }

    public String errorMessage() {
        return this.message;
    }
}
