package io.automq.connect.operations.http.operation;

import io.automq.connect.operations.OperationResult;

import org.apache.http.HttpEntity;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.entity.ContentType;

import java.io.IOException;
import java.util.List;

public interface HttpResponseParser<ContextT extends HttpOperationContext<?>> {
    public List<ContentType> supportedContentTypes();

    public void parseResponse(HttpRequestBase var1, HttpEntity var2, OperationResult<ContextT> var3)
            throws IOException, InterruptedException;
}
