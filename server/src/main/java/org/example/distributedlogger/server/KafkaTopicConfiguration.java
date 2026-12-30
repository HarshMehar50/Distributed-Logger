package org.example.distributedlogger.server;

import org.apache.kafka.clients.admin.NewTopic;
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

}
