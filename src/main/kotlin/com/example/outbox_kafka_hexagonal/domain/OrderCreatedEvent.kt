package com.example.outbox_kafka_hexagonal.domain

import java.math.BigDecimal
import java.time.Instant
import java.util.UUID

/**
 * 도메인 이벤트. 이 시점에는 아직 Kafka나 DB와 아무 상관이 없다.
 * "이런 일이 있었다"는 사실만 표현한다.
 */
data class OrderCreatedEvent(
	val orderId: UUID,
	val productName: String,
	val quantity: Int,
	val totalAmount: BigDecimal,
	val occurredAt: Instant,
) {
	companion object {
		const val EVENT_TYPE = "OrderCreated"
	}
}
