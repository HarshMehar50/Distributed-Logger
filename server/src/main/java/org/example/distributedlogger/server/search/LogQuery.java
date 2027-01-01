package org.example.distributedlogger.server.search;

import java.time.Instant;
import java.util.Set;
import org.example.distributedlogger.common.LogLevel;

// What to search for. Null, or no levels, means any. Includes from but not to.
record LogQuery(
        String service,
        Set<LogLevel> levels,
        Instant from,
        Instant to,
        String traceId,
        String text,
        Cursor after) {
}
