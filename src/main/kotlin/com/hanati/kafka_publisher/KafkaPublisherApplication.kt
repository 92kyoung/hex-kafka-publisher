package com.hanati.kafka_publisher

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.scheduling.annotation.EnableScheduling

@EnableScheduling
@SpringBootApplication
class KafkaPublisherApplication

fun main(args: Array<String>) {
	runApplication<KafkaPublisherApplication>(*args)
}
