package com.example.outbox_kafka_hexagonal.adapter.outgoing.persistence

import com.example.outbox_kafka_hexagonal.domain.Order
import com.example.outbox_kafka_hexagonal.domain.OrderStatus
import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.Id
import jakarta.persistence.Table
import java.math.BigDecimal
import java.time.Instant
import java.util.UUID

@Entity
@Table(name = "orders")
class OrderJpaEntity(
	@Id
	val id: UUID,

	@Column(nullable = false)
	val productName: String,

	@Column(nullable = false)
	val quantity: Int,

	@Column(nullable = false)
	val price: BigDecimal,

	@Enumerated(EnumType.STRING)
	@Column(nullable = false)
	val status: OrderStatus,

	@Column(nullable = false)
	val createdAt: Instant,
) {
	fun toDomain(): Order = Order(
		id = id,
		productName = productName,
		quantity = quantity,
		price = price,
		status = status,
		createdAt = createdAt,
	)

	companion object {
		fun fromDomain(order: Order): OrderJpaEntity = OrderJpaEntity(
			id = order.id,
			productName = order.productName,
			quantity = order.quantity,
			price = order.price,
			status = order.status,
			createdAt = order.createdAt,
		)
	}
}
