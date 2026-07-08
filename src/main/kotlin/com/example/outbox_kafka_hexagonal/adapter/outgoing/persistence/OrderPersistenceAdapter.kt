package com.example.outbox_kafka_hexagonal.adapter.outgoing.persistence

import com.example.outbox_kafka_hexagonal.application.port.outgoing.SaveOrderPort
import com.example.outbox_kafka_hexagonal.domain.Order
import org.springframework.stereotype.Component

@Component
class OrderPersistenceAdapter(
	private val orderJpaRepository: OrderJpaRepository,
) : SaveOrderPort {

	override fun save(order: Order): Order {
		val saved = orderJpaRepository.save(OrderJpaEntity.fromDomain(order))
		return saved.toDomain()
	}
}
