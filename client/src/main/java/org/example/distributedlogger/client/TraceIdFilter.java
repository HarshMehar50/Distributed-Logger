package org.example.distributedlogger.client;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.slf4j.MDC;
import org.springframework.web.filter.OncePerRequestFilter;

public class TraceIdFilter extends OncePerRequestFilter {

    private static final String ATTRIBUTE = TraceIdFilter.class.getName();

    // The id that a failed request left on this thread, see below.
    private static final ThreadLocal<String> LEFT_BEHIND = new ThreadLocal<>();

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        removeLeftBehind();
        String previous = MDC.get(TraceIds.MDC_KEY);
        String traceId = traceId(request, previous);
        // For the parts of this request that run later or on another thread, see below.
        request.setAttribute(ATTRIBUTE, traceId);
        if (!response.isCommitted())
            response.setHeader(TraceIds.HEADER, traceId);

        MDC.put(TraceIds.MDC_KEY, traceId);
        boolean failed = true;
        try {
            chain.doFilter(request, response);
            failed = false;
        } finally {
            if (previous != null) {
                MDC.put(TraceIds.MDC_KEY, previous);
            } else if (failed) {
                // The web server logs the exception only after this, and that line needs the id most.
                LEFT_BEHIND.set(traceId);
            } else
                MDC.remove(TraceIds.MDC_KEY);
        }
    }

    // Threads are reused, so the next request must not inherit the id. Usually it is gone before that,
    // because the error page of the failed request comes through here too.
    private static void removeLeftBehind() {
        String traceId = LEFT_BEHIND.get();
        if (traceId != null) {
            LEFT_BEHIND.remove();
            if (traceId.equals(MDC.get(TraceIds.MDC_KEY)))
                MDC.remove(TraceIds.MDC_KEY);
        }
    }

    private static String traceId(HttpServletRequest request, String current) {
        if (request.getAttribute(ATTRIBUTE) instanceof String known)
            return known;
        // Set already if the service uses a tracing library.
        if (current != null)
            return current;
        String received = request.getHeader(TraceIds.HEADER);
        return TraceIds.isValid(received) ? received : TraceIds.create();
    }

    @Override
    protected boolean shouldNotFilterAsyncDispatch() {
        return false;
    }

    @Override
    protected boolean shouldNotFilterErrorDispatch() {
        return false;
    }

}
