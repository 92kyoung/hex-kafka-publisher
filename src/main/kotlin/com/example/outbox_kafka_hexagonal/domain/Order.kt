package com.example.outbox_kafka_hexagonal.domain

import java.math.BigDecimal
import java.time.Instant
import java.util.UUID

/**
 * 순수 도메인 모델. Spring, JPA 어노테이션에 의존하지 않는다.
 */
data class Order(
	val id: UUID = UUID.randomUUID(),
	val productName: String,
	val quantity: Int,
	val price: BigDecimal,
	val status: OrderStatus = OrderStatus.CREATED,
	val createdAt: Instant = Instant.now(),
) {
	init {
		require(quantity > 0) { "수량은 1 이상이어야 합니다." }
		require(price >= BigDecimal.ZERO) { "가격은 0 이상이어야 합니다." }
	}

	fun totalAmount(): BigDecimal = price.multiply(BigDecimal(quantity))

	fun toCreatedEvent(): OrderCreatedEvent = OrderCreatedEvent(
		orderId = this.id,
		productName = this.productName,
		quantity = this.quantity,
		totalAmount = this.totalAmount(),
		occurredAt = Instant.now(),
	)
}

enum class OrderStatus {
	CREATED,
	CONFIRMED,
	CANCELLED,
}
