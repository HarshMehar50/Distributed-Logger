package org.example.distributedlogger.server.storage;

import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.util.backoff.ExponentialBackOff;

@Configuration
class StorageConfiguration {

    private static final Logger log = LoggerFactory.getLogger(StorageConfiguration.class);

    /*
      Retries a failed batch until it succeeds, with pauses that grow from 1 to 30 seconds. Giving up
      would lose the batch, and Kafka keeps the events that arrive in the meantime. Events that can never
      be stored do not get here, because LogEventConsumer sets them aside.
     */
    @Bean
    DefaultErrorHandler storageErrorHandler() {
        ExponentialBackOff backOff = new ExponentialBackOff(1000, 2);
        backOff.setMaxInterval(30_000);
        DefaultErrorHandler handler = new DefaultErrorHandler(backOff);
        // By default some exceptions, such as ClassCastException, skip the batch instead.
        handler.setClassifications(Map.of(), true);
        handler.setRetryListeners(new FailureLog());
        return handler;
    }

    // Without this, nothing would say why no events are being stored.
    private static class FailureLog implements RetryListener {

        @Override
        public void failedDelivery(ConsumerRecords<?, ?> messages, Exception e, int attempt) {
            log.warn("Could not store a batch of {} events, attempt {}. Trying again. Cause: {}",
                    messages.count(), attempt, NestedExceptionUtils.getMostSpecificCause(e).toString());
        }

        // For listeners that take one message at a time, which this server does not have.
        @Override
        public void failedDelivery(ConsumerRecord<?, ?> message, Exception e, int attempt) {
        }

    }

}
