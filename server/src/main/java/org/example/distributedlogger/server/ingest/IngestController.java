package org.example.distributedlogger.server.ingest;

import java.time.Clock;
import java.util.List;
import org.example.distributedlogger.common.LogEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DatabindException;

@RestController
class IngestController {

    record Batch(List<LogEvent> events) {
    }

    record Accepted(int accepted) {
    }

    private static final Logger log = LoggerFactory.getLogger(IngestController.class);

    private final LogEventValidator validator;
    private final LogEventProducer producer;

    IngestController(IngestProperties properties, LogEventProducer producer) {
        this.validator = new LogEventValidator(properties.maxEvents(), Clock.systemUTC());
        this.producer = producer;
    }

    // A batch is accepted or refused as a whole.
    @PostMapping("/logs")
    ResponseEntity<?> ingest(@RequestBody Batch batch) {
        List<String> errors = validator.validate(batch.events());
        if (!errors.isEmpty()) {
            return ResponseEntity.of(invalid(errors)).build();
        }
        producer.send(batch.events());
        return ResponseEntity.accepted().body(new Accepted(batch.events().size()));
    }

    // Names the field that could not be read, such as an unknown level.
    @ExceptionHandler
    ProblemDetail unreadable(HttpMessageNotReadableException e) {
        if (e.getCause() instanceof DatabindException cause && !cause.getPath().isEmpty()) {
            return invalid(List.of(path(cause) + ": is not a known field or has an invalid value"));
        }
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "The body is missing or is not valid JSON");
    }

    @ExceptionHandler
    ResponseEntity<ProblemDetail> unavailable(KafkaUnavailableException e) {
        log.warn("Refused a batch because Kafka did not store it: {}", e.getCause().getMessage());
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.RETRY_AFTER, "5")
                .body(ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
                        "The events could not be stored. Send the same batch again later"));
    }

    private static ProblemDetail invalid(List<String> errors) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "The batch is not valid");
        problem.setProperty("errors", errors);
        return problem;
    }

    // Such as events[3].level
    private static String path(DatabindException e) {
        StringBuilder path = new StringBuilder();
        for (JacksonException.Reference part : e.getPath()) {
            if (part.getPropertyName() == null) {
                path.append('[').append(part.getIndex()).append(']');
            } else {
                path.append(path.isEmpty() ? "" : ".").append(part.getPropertyName());
            }
        }
        return path.toString();
    }

}
