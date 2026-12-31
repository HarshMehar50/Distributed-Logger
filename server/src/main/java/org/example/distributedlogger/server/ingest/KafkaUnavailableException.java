package org.example.distributedlogger.server.ingest;

class KafkaUnavailableException extends RuntimeException {

    KafkaUnavailableException(Throwable cause) {
        super("Kafka did not store the events", cause);
    }

}
