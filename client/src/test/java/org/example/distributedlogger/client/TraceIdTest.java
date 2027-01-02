package org.example.distributedlogger.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.http.HttpMethod;
import org.springframework.mock.http.client.MockClientHttpRequest;
import org.springframework.mock.http.client.MockClientHttpResponse;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class TraceIdTest {

    private final MockHttpServletRequest request = new MockHttpServletRequest();
    private final MockHttpServletResponse response = new MockHttpServletResponse();

    @AfterEach
    void clear() {
        MDC.clear();
    }

    @Test
    void usesTheIdOfTheCaller() throws Exception {
        request.addHeader("X-Trace-Id", "trace-1");

        assertThat(idDuringRequest()).isEqualTo("trace-1");
        assertThat(response.getHeader("X-Trace-Id")).isEqualTo("trace-1");
        assertThat(MDC.get("traceId")).isNull();
    }

    @Test
    void createsAnIdIfThereIsNoneOrItIsInvalid() throws Exception {
        String first = idDuringRequest();
        assertThat(first).matches("[0-9a-f]{32}");

        MockHttpServletRequest other = new MockHttpServletRequest();
        other.addHeader("X-Trace-Id", "fake\nlog line");
        new TraceIdFilter().doFilter(other, response,
                (req, res) -> assertThat(MDC.get("traceId")).matches("[0-9a-f]{32}").isNotEqualTo(first));
    }

    @Test
    void keepsTheIdOfATracingLibrary() throws Exception {
        MDC.put("traceId", "from-library");
        request.addHeader("X-Trace-Id", "from-caller");

        assertThat(idDuringRequest()).isEqualTo("from-library");
        assertThat(MDC.get("traceId")).isEqualTo("from-library");
    }

    // The web server logs the exception after all filters are done.
    @Test
    void keepsTheIdAfterAFailureButNotForTheNextRequest() throws Exception {
        request.addHeader("X-Trace-Id", "failed");
        assertThatThrownBy(() -> new TraceIdFilter().doFilter(request, response, (req, res) -> {
            throw new IllegalStateException("Failed");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(MDC.get("traceId")).isEqualTo("failed");

        new TraceIdFilter().doFilter(new MockHttpServletRequest(), new MockHttpServletResponse(),
                (req, res) -> assertThat(MDC.get("traceId")).matches("[0-9a-f]{32}"));
        assertThat(MDC.get("traceId")).isNull();
    }

    @Test
    void passesTheIdOn() throws Exception {
        assertThat(headerSent()).isNull();

        MDC.put("traceId", "trace-1");
        assertThat(headerSent()).isEqualTo("trace-1");

        MDC.put("traceId", "not valid\n");
        assertThat(headerSent()).isNull();
    }

    private String idDuringRequest() throws Exception {
        AtomicReference<String> id = new AtomicReference<>();
        new TraceIdFilter().doFilter(request, response, (req, res) -> id.set(MDC.get("traceId")));
        return id.get();
    }

    private static String headerSent() throws Exception {
        MockClientHttpRequest request = new MockClientHttpRequest(HttpMethod.GET, "http://localhost");
        new TraceIdInterceptor().intercept(request, new byte[0], (req, body) -> new MockClientHttpResponse());
        return request.getHeaders().getFirst("X-Trace-Id");
    }

}
