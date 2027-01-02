package org.example.distributedlogger.client;

import java.util.UUID;
import java.util.regex.Pattern;

// The id shared by everything that is logged for one request, across services.
public final class TraceIds {
    public static final String MDC_KEY = "traceId";

    // Carries the id from one service to the next.
    public static final String HEADER = "X-Trace-Id";

    private static final Pattern VALID = Pattern.compile("[A-Za-z0-9._-]{1,100}");

    private TraceIds() {
    }

    static String create() {
        return UUID.randomUUID().toString().replace("-", "");
    }

    // Anyone can send the header, so it must not be able to put just anything in the logs.
    static boolean isValid(String traceId) {
        return traceId != null && VALID.matcher(traceId).matches();
    }

}
