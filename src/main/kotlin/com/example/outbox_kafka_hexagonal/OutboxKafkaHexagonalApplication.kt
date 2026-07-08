package com.example.outbox_kafka_hexagonal

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.scheduling.annotation.EnableScheduling

@EnableScheduling
@SpringBootApplication
class OutboxKafkaHexagonalApplication

fun main(args: Array<String>) {
	runApplication<OutboxKafkaHexagonalApplication>(*args)
}
