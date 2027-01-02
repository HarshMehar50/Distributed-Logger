package org.example.distributedlogger.client;

import java.io.IOException;
import org.slf4j.MDC;
import org.springframework.http.HttpRequest;
import org.springframework.http.client.ClientHttpRequestExecution;
import org.springframework.http.client.ClientHttpRequestInterceptor;
import org.springframework.http.client.ClientHttpResponse;

// Passes the current trace id on to the services that a RestClient or RestTemplate calls.
public class TraceIdInterceptor implements ClientHttpRequestInterceptor {

    @Override
    public ClientHttpResponse intercept(HttpRequest request, byte[] body, ClientHttpRequestExecution execution)
            throws IOException {
        String traceId = MDC.get(TraceIds.MDC_KEY);
        // An invalid one would be replaced by the receiver, and could even break the request.
        if (TraceIds.isValid(traceId) && !request.getHeaders().containsHeader(TraceIds.HEADER))
            request.getHeaders().set(TraceIds.HEADER, traceId);
        return execution.execute(request, body);
    }

}
