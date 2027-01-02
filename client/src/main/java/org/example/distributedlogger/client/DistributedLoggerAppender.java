package org.example.distributedlogger.client;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import ch.qos.logback.core.util.FileSize;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.example.distributedlogger.common.LogEvent;
import org.example.distributedlogger.common.LogLevel;
import tools.jackson.databind.json.JsonMapper;

/*
  Sends everything a service logs to the log server, in the background. Logging never waits for the
  server: while it cannot be reached, events are kept in memory, and once that is full, they are dropped.
 */
public class DistributedLoggerAppender extends UnsynchronizedAppenderBase<ILoggingEvent> {

    // Well below what the server accepts, which is 1000 events and 5 MB.
    private static final int BATCH_EVENTS = 500;
    private static final long BATCH_BYTES = 1024 * 1024;

    private static final JsonMapper JSON = new JsonMapper();

    private String url = "http://localhost:8091";
    private String service;
    private String instance;
    private long bufferBytes = 16 * 1024 * 1024;
    private long lingerMillis = 500;
    private long shutdownMillis = 5000;

    private LogEventFactory factory;
    private LogBuffer buffer;
    private LogSender sender;
    private Thread thread;

    public void setUrl(String url) {
        this.url = url;
    }

    public void setService(String service) {
        this.service = service;
    }

    public void setInstance(String instance) {
        this.instance = instance;
    }

    public void setBufferSize(FileSize bufferSize) {
        this.bufferBytes = bufferSize.getSize();
    }

    public void setLingerMillis(long lingerMillis) {
        this.lingerMillis = lingerMillis;
    }

    public void setShutdownMillis(long shutdownMillis) {
        this.shutdownMillis = shutdownMillis;
    }

    @Override
    public void start() {
        if (isStarted())
            return;

        if (service == null || service.isBlank()) {
            addError("The service name is missing, so no logs will be sent");
            return;
        }
        URI uri;
        try {
            uri = URI.create(url.strip().replaceAll("/+$", "") + "/logs");
            if (uri.getHost() == null || !uri.getScheme().matches("https?")) {
                throw new IllegalArgumentException("Not an http address");
            }
        } catch (IllegalArgumentException e) {
            addError("The url is not valid, so no logs will be sent: " + url, e);
            return;
        }
        String name = instance == null || instance.isBlank() ? defaultInstance() : instance;
        factory = new LogEventFactory(service, name);
        buffer = new LogBuffer(bufferBytes, BATCH_EVENTS, BATCH_BYTES);
        sender = new LogSender(buffer, uri, Duration.ofMillis(lingerMillis), this::droppedNotice, this::report);
        thread = new Thread(sender, "distributed-logger");
        thread.setDaemon(true);
        thread.start();
        super.start();
    }

    @Override
    protected void append(ILoggingEvent event) {
        buffer.add(JSON.writeValueAsBytes(factory.create(event)));
    }

    // Sends what is left, for a limited time.
    @Override
    public void stop() {
        if (!isStarted())
            return;

        super.stop();
        buffer.close();
        try {
            thread.join(Math.max(1, shutdownMillis));
            if (thread.isAlive()) {
                int unsent = sender.unsent();
                thread.interrupt();
                report(unsent + " log events were not sent before the service stopped");
            }
        } catch (InterruptedException e) {
            thread.interrupt();
            Thread.currentThread().interrupt();
        }
    }

    private byte[] droppedNotice(long count) {
        return JSON.writeValueAsBytes(new LogEvent(UUID.randomUUID(), Instant.now(), LogLevel.WARN,
                factory.service(), factory.instance(),
                count + " log events were dropped because the log server could not keep up or be reached",
                null, null, Map.of("logger", DistributedLoggerAppender.class.getName())));
    }

    // To the console, because logging it would send it here. Logback itself only shows its own status
    // messages while it starts.
    private void report(String problem) {
        addWarn(problem);
        System.err.println("[distributed-logger] " + problem);
    }

    private static String defaultInstance() {
        String host;
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            host = "unknown";
        }
        return host + "-" + ProcessHandle.current().pid();
    }

}
