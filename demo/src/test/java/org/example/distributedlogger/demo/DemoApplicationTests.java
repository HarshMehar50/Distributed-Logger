package org.example.distributedlogger.demo;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

// The application calls itself here, so it plays both services. There is no log server, which must not
// matter to it.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT, properties = {
        "server.port=18101", "demo.payments-url=http://127.0.0.1:18101", "demo.log-server-url=http://127.0.0.1:1"})
@ExtendWith(OutputCaptureExtension.class)
class DemoApplicationTests {

    @Test
    void bothServicesLogTheSameTraceId(CapturedOutput output) throws Exception {
        HttpResponse<String> response = order(7);

        assertThat(response.statusCode()).isEqualTo(200);
        String traceId = response.headers().firstValue("X-Trace-Id").orElseThrow();
        assertThat(output.getOut().lines().filter(line -> line.contains("[" + traceId + "]")))
                .anyMatch(line -> line.contains("Received order 7"))
                .anyMatch(line -> line.contains("Charging the card"))
                .anyMatch(line -> line.contains("Completed order 7"));
    }

    @Test
    void errorsHaveTheTraceIdToo(CapturedOutput output) throws Exception {
        HttpResponse<String> response = order(13);

        assertThat(response.statusCode()).isEqualTo(502);
        String traceId = response.headers().firstValue("X-Trace-Id").orElseThrow();
        assertThat(output.getOut().lines().filter(line -> line.contains("[" + traceId + "]")))
                .anyMatch(line -> line.contains("The card was declined"))
                .anyMatch(line -> line.contains("Order 13 failed"));
    }

    private static HttpResponse<String> order(int id) throws Exception {
        try (HttpClient http = HttpClient.newHttpClient()) {
            return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:18101/orders/" + id))
                    .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
        }
    }

}
