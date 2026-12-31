package org.example.distributedlogger.server;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
class KafkaTopicConfiguration {

    // Created at startup if missing. Each partition is read by one consumer, so the number of
    // partitions limits how many consumers can share the work.
    @Bean
    NewTopic logEventsTopic(
            @Value("${logger.topic.name}") String name,
            @Value("${logger.topic.partitions}") int partitions,
            @Value("${logger.topic.replicas}") int replicas) {
        return TopicBuilder.name(name).partitions(partitions).replicas(replicas).build();
    }

    // Events that could not be stored. There should be few, so one partition is enough.
    @Bean
    NewTopic deadLetterTopic(
            @Value("${logger.topic.dead-letter-name}") String name,
            @Value("${logger.topic.replicas}") int replicas) {
        return TopicBuilder.name(name).partitions(1).replicas(replicas)
                // Room for the largest event plus the headers that are added here.
                .config(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, String.valueOf(2 * 1024 * 1024))
                .build();
    }

}
