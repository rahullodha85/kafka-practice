package com.example.kafka.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.Arrays;

@Configuration
public class KafkaTopicConfig {

    @Value("${spring.kafka.producer.number-of-partitions}")
    private int numberOfPartitions;

    @Value("${spring.kafka.producer.replication-factor}")
    private int replicationFactor;

    @Bean
    public KafkaAdmin.NewTopics allTopics() {
        return new KafkaAdmin.NewTopics(
                Arrays.stream(Topics.values())
                        .map(t -> TopicBuilder.name(t.getName())
                                .partitions(numberOfPartitions)
                                .replicas(replicationFactor)
                                .build())
                        .toArray(org.apache.kafka.clients.admin.NewTopic[]::new)
        );
    }
}
