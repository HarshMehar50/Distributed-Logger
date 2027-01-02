package org.example.distributedlogger.demo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

@RestController
class OrderController {

    private static final Logger log = LoggerFactory.getLogger(OrderController.class);

    private final RestClient payments;

    OrderController(RestClient.Builder builder, @Value("${demo.payments-url}") String paymentsUrl) {
        this.payments = builder.baseUrl(paymentsUrl).build();
    }

    @PostMapping("/orders/{id}")
    ResponseEntity<String> order(@PathVariable int id) {
        log.info("Received order {}", id);
        try {
            payments.post().uri("/payments/{id}", id).retrieve().toBodilessEntity();
        } catch (RestClientException e) {
            log.error("Order {} failed", id, e);
            return ResponseEntity.status(HttpStatus.BAD_GATEWAY).body("The payment failed\n");
        }
        log.info("Completed order {}", id);
        return ResponseEntity.ok("Done\n");
    }

}
