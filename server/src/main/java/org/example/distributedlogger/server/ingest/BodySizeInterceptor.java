package org.example.distributedlogger.server.ingest;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.util.unit.DataSize;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.HandlerInterceptor;

/*
  Refuses requests that are too large before their body is read into memory. That needs the size to be
  known up front, so requests that do not state it are refused too.
 */
class BodySizeInterceptor implements HandlerInterceptor {

    private final long maxBytes;

    BodySizeInterceptor(DataSize max) {
        maxBytes = max.toBytes();
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        if (HttpMethod.POST.matches(request.getMethod())) {
            long length = request.getContentLengthLong();
            if (length < 0) {
                throw new ResponseStatusException(HttpStatus.LENGTH_REQUIRED, "Content-Length is required");
            }
            if (length > maxBytes) {
                throw new ResponseStatusException(HttpStatus.CONTENT_TOO_LARGE,
                        "The body must not be larger than " + maxBytes + " bytes");
            }
        }
        return true;
    }

}
