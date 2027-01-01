package org.example.distributedlogger.server.search;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import org.example.distributedlogger.common.LogEvent;
import org.example.distributedlogger.common.LogLevel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
class SearchController {

    // nextCursor is the cursor for the next page, or null on the last page.
    record LogPage(List<LogEvent> events, String nextCursor) {
    }

    // truncated means that the trace has more events than are shown.
    record Trace(String traceId, List<LogEvent> events, boolean truncated) {
    }

    private static final int MAX_LIMIT = 200;
    private static final int MAX_TRACE = 1000;
    private static final Instant MAX_TIME = Instant.parse("9999-12-31T23:59:59Z");

    private static final Logger log = LoggerFactory.getLogger(SearchController.class);

    private final LogSearchRepository logs;

    SearchController(LogSearchRepository logs) {
        this.logs = logs;
    }

    @GetMapping("/logs")
    LogPage search(
            @RequestParam(required = false) String service,
            @RequestParam(defaultValue = "") Set<LogLevel> level,
            @RequestParam(required = false) Instant from,
            @RequestParam(required = false) Instant to,
            @RequestParam(required = false) String traceId,
            @RequestParam(required = false) String text,
            @RequestParam(required = false) String cursor,
            @RequestParam(defaultValue = "50") int limit) {
        require(limit >= 1 && limit <= MAX_LIMIT, "limit must be between 1 and " + MAX_LIMIT);
        require(isPossible(from) && isPossible(to), "from and to must be between 1970 and 9999");
        require(from == null || to == null || from.isBefore(to), "from must be before to");

        LogQuery query = new LogQuery(blankToNull(service), level, from, to, blankToNull(traceId),
                blankToNull(text), parse(blankToNull(cursor)));
        // One extra event tells us whether there is another page.
        List<LogEvent> found = logs.search(query, limit + 1);
        if (found.size() <= limit)
            return new LogPage(found, null);

        List<LogEvent> page = found.subList(0, limit);
        return new LogPage(page, Cursor.at(page.getLast()).toString());
    }

    // Everything logged for one request, across all services.
    @GetMapping("/traces/{traceId}")
    Trace trace(@PathVariable String traceId) {
        List<LogEvent> found = logs.trace(traceId, MAX_TRACE + 1);
        if (found.isEmpty())
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "No logs with this trace id");
        boolean truncated = found.size() > MAX_TRACE;
        return new Trace(traceId, truncated ? found.subList(0, MAX_TRACE) : found, truncated);
    }

    @ExceptionHandler
    ProblemDetail tooSlow(QueryTimeoutException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "The search took too long. Narrow it down, for example with from and to");
    }

    @ExceptionHandler
    ProblemDetail unavailable(DataAccessResourceFailureException e) {
        log.warn("A search failed because the database cannot be reached: {}", e.getMessage());
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "The database cannot be reached");
    }

    private static Cursor parse(String cursor) {
        if (cursor == null) {
            return null;
        }
        try {
            Cursor parsed = Cursor.parse(cursor);
            require(isPossible(parsed.timestamp()), "cursor is not valid");
            return parsed;
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "cursor is not valid", e);
        }
    }

    private static boolean isPossible(Instant time) {
        return time == null || !time.isBefore(Instant.EPOCH) && !time.isAfter(MAX_TIME);
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value;
    }

    private static void require(boolean valid, String message) {
        if (!valid)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, message);
    }

}
