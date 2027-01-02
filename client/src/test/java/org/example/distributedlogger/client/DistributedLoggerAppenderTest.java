package org.example.distributedlogger.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.core.util.FileSize;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.example.distributedlogger.common.LogEvent;
import org.example.distributedlogger.common.LogEventLimits;
import org.example.distributedlogger.common.LogLevel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.helpers.BasicMDCAdapter;

class DistributedLoggerAppenderTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    // Separate from the logging of the tests themselves.
    private final LoggerContext context = new LoggerContext();
    private final DistributedLoggerAppender appender = new DistributedLoggerAppender();
    private final Logger log = context.getLogger("test.Orders");
    private LogServerStub server;

    @BeforeEach
    void startServer() throws IOException {
        server = new LogServerStub();
        context.setMDCAdapter(new BasicMDCAdapter());
        appender.setContext(context);
        appender.setUrl("http://localhost:" + server.port() + "/");
        appender.setService("orders");
        appender.setInstance("orders-1");
        appender.setLingerMillis(50);
        appender.setShutdownMillis(300);
        log.setLevel(Level.ALL);
        log.addAppender(appender);
    }

    @AfterEach
    void stop() {
        appender.stop();
        server.close();
    }

    @Test
    void sendsEverythingThatIsKnownAboutAnEvent() {
        appender.start();
        context.getMDCAdapter().put("traceId", "trace-1");
        context.getMDCAdapter().put("customer", "7");
        Instant before = Instant.now();

        log.atError().setCause(new IllegalStateException("Declined", new IOException("Root cause")))
                .addKeyValue("orderId", 42).log("Payment of {} failed", "5 €");

        LogEvent event = awaitEvents(1).getFirst();
        assertThat(event.id()).isNotNull();
        assertThat(event.timestamp()).isBetween(before.minusMillis(50), Instant.now());
        assertThat(event.level()).isEqualTo(LogLevel.ERROR);
        assertThat(event.service()).isEqualTo("orders");
        assertThat(event.instance()).isEqualTo("orders-1");
        assertThat(event.message()).isEqualTo("Payment of 5 € failed");
        assertThat(event.traceId()).isEqualTo("trace-1");
        assertThat(event.stackTrace()).contains("IllegalStateException: Declined", "Root cause",
                "DistributedLoggerAppenderTest");
        assertThat(event.attributes()).containsEntry("logger", "test.Orders").containsEntry("orderId", "42")
                .containsEntry("customer", "7").containsKey("thread").doesNotContainKey("traceId");
    }

    @Test
    void sendsEventsTogether() {
        appender.start();

        for (int i = 0; i < 1200; i++) {
            log.info("Hello {}", i);
        }

        assertThat(awaitEvents(1200)).extracting(LogEvent::message).startsWith("Hello 0", "Hello 1")
                .endsWith("Hello 1199");
        assertThat(server.batches).allSatisfy(batch -> assertThat(batch.events()).hasSizeLessThanOrEqualTo(500));
        assertThat(server.batches).hasSizeLessThan(20);
    }

    @Test
    void cutsWhatIsTooLongForTheServer() {
        appender.start();

        log.atInfo().addKeyValue("x".repeat(500), "y".repeat(5000)).log("z".repeat(100_000));

        LogEvent event = awaitEvents(1).getFirst();
        assertThat(event.message()).hasSize(LogEventLimits.MESSAGE).endsWith("(cut)");
        assertThat(event.attributes().get("x".repeat(LogEventLimits.ATTRIBUTE_NAME)))
                .hasSize(LogEventLimits.ATTRIBUTE_VALUE);
    }

    @Test
    void sendsTheSameBatchAgainUntilTheServerAcceptsIt() {
        server.status = 503;
        appender.start();

        log.info("Hello");
        await().atMost(TIMEOUT).until(() -> server.batches.size() >= 2);
        server.status = 202;
        int attempts = server.batches.size();
        await().atMost(TIMEOUT).until(() -> server.batches.size() > attempts);

        // The same id, so that the server can tell that it is the same event.
        assertThat(server.events()).extracting(LogEvent::id).containsOnly(server.events().getFirst().id());
    }

    @Test
    void sendsWhatWasLoggedWhileTheServerWasDown() throws IOException {
        int port = server.port();
        server.close();
        appender.start();

        log.info("Logged while the server was down");
        await().pollDelay(Duration.ofMillis(300)).until(() -> true);
        server = new LogServerStub(port);

        assertThat(awaitEvents(1)).extracting(LogEvent::message).containsExactly("Logged while the server was down");
    }

    @Test
    void doesNotRepeatABatchThatTheServerCallsInvalid() {
        server.status = 400;
        appender.start();
        log.info("Refused");
        awaitEvents(1);

        server.status = 202;
        log.info("Accepted");

        assertThat(awaitEvents(2)).extracting(LogEvent::message).containsExactly("Refused", "Accepted");
    }

    @Test
    void dropsAndCountsEventsInsteadOfBlockingTheService() {
        server.status = 503;
        appender.setBufferSize(FileSize.valueOf("100KB"));
        appender.start();

        long start = System.nanoTime();
        for (int i = 0; i < 20_000; i++) {
            log.info("Hello {}", i);
        }
        Duration duration = Duration.ofNanos(System.nanoTime() - start);
        server.status = 202;

        // If logging waited for the server even once, this would take seconds more.
        assertThat(duration).isLessThan(Duration.ofSeconds(5));
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(server.events()).anySatisfy(event -> {
            assertThat(event.message()).contains("log events were dropped");
            assertThat(event.level()).isEqualTo(LogLevel.WARN);
        }));
        // Every event was either sent or counted. Repeated batches count once.
        await().atMost(TIMEOUT).untilAsserted(() -> {
            long sent = server.events().stream().filter(event -> event.message().startsWith("Hello"))
                    .map(LogEvent::id).distinct().count();
            long dropped = server.events().stream().filter(event -> event.message().contains("were dropped"))
                    .collect(java.util.stream.Collectors.toMap(LogEvent::id,
                            event -> Long.parseLong(event.message().split(" ")[0]), (a, b) -> a))
                    .values().stream().mapToLong(Long::longValue).sum();
            assertThat(sent + dropped).isEqualTo(20_000);
            assertThat(sent).isPositive();
        });
    }

    @Test
    void sendsTheLastEventsWhenTheServiceStops() {
        appender.setLingerMillis(60_000);
        appender.setShutdownMillis(5000);
        appender.start();
        for (int i = 0; i < 1200; i++) {
            log.info("Hello {}", i);
        }

        appender.stop();

        assertThat(server.events()).hasSize(1200);
    }

    @Test
    void doesNotKeepTheServiceFromStopping() {
        server.status = 503;
        appender.start();
        log.info("Hello");

        long start = System.nanoTime();
        appender.stop();

        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(2));
    }

    @Test
    void canBeStartedAgain() {
        appender.start();
        appender.stop();
        appender.start();

        log.info("Hello");

        awaitEvents(1);
    }

    @Test
    void doesNotStartWithoutWhatItNeeds() {
        for (String url : List.of("localhost:8091", "nonsense", "ftp://localhost", "http://")) {
            appender.setUrl(url);
            appender.start();
            assertThat(appender.isStarted()).as(url).isFalse();
        }
        appender.setUrl("http://localhost");
        appender.setService(" ");
        appender.start();
        assertThat(appender.isStarted()).isFalse();
        // The service itself must go on as if nothing happened.
        log.info("Hello " + UUID.randomUUID());
    }

    private List<LogEvent> awaitEvents(int count) {
        await().atMost(TIMEOUT).until(() -> server.events().size() >= count);
        assertThat(server.events()).hasSize(count);
        return server.events();
    }

}
