package com.hanati.kafka_publisher.adapter.outgoing.kafka

import org.apache.kafka.clients.admin.NewTopic
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.TopicBuilder

@Configuration
class KafkaTopicConfig {

	@Bean
	fun onchainOutboxCommandTopic(
		@Value("\${outbox.relay.topic:onchain.outbox.command}") topic: String,
	): NewTopic =
		TopicBuilder.name(topic)
			.partitions(3)
			.replicas(1)
			.build()
}
