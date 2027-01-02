package org.example.distributedlogger.client;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;
import java.util.function.LongFunction;

// Sends what is in the buffer, on a thread of its own.
class LogSender implements Runnable {

    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(5);
    // Longer than the server waits for Kafka, which is 15 seconds at most.
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(20);
    private static final long MIN_DELAY = 1000;
    private static final long MAX_DELAY = 30_000;
    // While the service is shutting down there is no time for longer pauses.
    private static final long CLOSING_DELAY = 200;

    private final LogBuffer buffer;
    private final URI uri;
    private final Duration linger;
    private final LongFunction<byte[]> droppedNotice;
    private final Consumer<String> problems;

    private HttpClient http;
    private boolean failing;
    // Events taken from the buffer but not delivered yet.
    private volatile int inFlight;

    LogSender(LogBuffer buffer, URI uri, Duration linger, LongFunction<byte[]> droppedNotice,
            Consumer<String> problems) {
        this.buffer = buffer;
        this.uri = uri;
        this.linger = linger;
        this.droppedNotice = droppedNotice;
        this.problems = problems;
    }

    @Override
    public void run() {
        http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(CONNECT_TIMEOUT).build();
        try {
            while (true) {
                List<byte[]> batch = buffer.take(linger);
                if (batch.isEmpty())
                    return;

                inFlight = batch.size();
                long dropped = buffer.takeDropped();
                if (dropped > 0)
                    batch.add(droppedNotice.apply(dropped));

                deliver(batch);
                inFlight = 0;
            }
        } catch (InterruptedException e) {
            // Stopped before everything was sent. The appender reports what is left.
        } finally {
            http.shutdownNow();
        }
    }

    int unsent() {
        return inFlight + buffer.size();
    }

    // Tries until the server has the batch. That is safe, because it stores each event id only once.
    private void deliver(List<byte[]> batch) throws InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(REQUEST_TIMEOUT)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body(batch)))
                .build();
        long delay = MIN_DELAY;
        while (true) {
            String problem;
            try {
                HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
                int status = response.statusCode();
                if (status / 100 == 2) {
                    if (failing) {
                        failing = false;
                        problems.accept("Logs are being sent to " + uri + " again");
                    }
                    return;
                }
                if (status == 400 || status == 411 || status == 413) {
                    // The same batch would be refused every time and hold up all others.
                    problems.accept("The server refused " + batch.size() + " log events: " + response.body());
                    return;
                }
                problem = "status " + status;
            } catch (IOException e) {
                problem = e.toString();
            }
            if (!failing) {
                failing = true;
                problems.accept("Cannot send logs to " + uri + " (" + problem + "). Trying again until it works");
            }
            if (buffer.isClosed())
                Thread.sleep(CLOSING_DELAY);
            else {
                // Partly random, so that services do not all come back at the same moment.
                buffer.pause(Duration.ofMillis(ThreadLocalRandom.current().nextLong(delay / 2, delay + 1)));
                delay = Math.min(delay * 2, MAX_DELAY);
            }
        }
    }

    private static byte[] body(List<byte[]> batch) {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.writeBytes("{\"events\":[".getBytes(StandardCharsets.UTF_8));
        for (int i = 0; i < batch.size(); i++) {
            if (i > 0)
                body.write(',');

            body.writeBytes(batch.get(i));
        }
        body.writeBytes("]}".getBytes(StandardCharsets.UTF_8));
        return body.toByteArray();
    }

}
