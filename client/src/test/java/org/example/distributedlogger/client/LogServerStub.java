package org.example.distributedlogger.client;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.example.distributedlogger.common.LogEvent;
import tools.jackson.databind.json.JsonMapper;

// Stands in for the log server. Remembers every batch and answers with the status it is told to.
class LogServerStub implements AutoCloseable {

    record Batch(List<LogEvent> events) {
    }

    private static final JsonMapper JSON = new JsonMapper();

    final List<Batch> batches = new CopyOnWriteArrayList<>();
    volatile int status = 202;

    private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
    private final HttpServer server;

    LogServerStub() throws IOException {
        this(0);
    }

    LogServerStub(int port) throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 0);
        server.setExecutor(threads);
        server.createContext("/logs", exchange -> {
            batches.add(JSON.readValue(exchange.getRequestBody().readAllBytes(), Batch.class));
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        });
        server.start();
    }

    int port() {
        return server.getAddress().getPort();
    }

    List<LogEvent> events() {
        return batches.stream().flatMap(batch -> batch.events().stream()).toList();
    }

    @Override
    public void close() {
        server.stop(0);
        threads.shutdownNow();
    }

}
