package org.example.distributedlogger.demo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class PaymentController {

    private static final Logger log = LoggerFactory.getLogger(PaymentController.class);

    @PostMapping("/payments/{orderId}")
    void pay(@PathVariable int orderId) {
        log.atInfo().addKeyValue("orderId", orderId).log("Charging the card");
        if (orderId == 13)
            throw new IllegalStateException("The card was declined");
    }

}
