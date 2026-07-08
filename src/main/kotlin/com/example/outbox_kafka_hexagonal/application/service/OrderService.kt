package com.example.outbox_kafka_hexagonal.application.service

import com.example.outbox_kafka_hexagonal.application.port.incoming.CreateOrderCommand
import com.example.outbox_kafka_hexagonal.application.port.incoming.CreateOrderResult
import com.example.outbox_kafka_hexagonal.application.port.incoming.CreateOrderUseCase
import com.example.outbox_kafka_hexagonal.application.port.outgoing.PublishEventPort
import com.example.outbox_kafka_hexagonal.application.port.outgoing.SaveOrderPort
import com.example.outbox_kafka_hexagonal.domain.Order
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

@Service
class OrderService(
	private val saveOrderPort: SaveOrderPort,
	private val publishEventPort: PublishEventPort,
) : CreateOrderUseCase {

	/**
	 * 핵심: 주문 저장 + 이벤트 아웃박스 저장이 하나의 트랜잭션으로 묶인다.
	 * 둘 중 하나라도 실패하면 전체 롤백된다 (Dual Write 문제 회피).
	 * 이 메서드는 Kafka에 대해 전혀 모른다 - PublishEventPort 뒤에서 무슨 일이 일어나는지 관심 없음.
	 */
	@Transactional
	override fun createOrder(command: CreateOrderCommand): CreateOrderResult {
		val order = Order(
			productName = command.productName,
			quantity = command.quantity,
			price = command.price,
		)

		val savedOrder = saveOrderPort.save(order)

		publishEventPort.publishOrderCreated(savedOrder.toCreatedEvent())

		return CreateOrderResult(orderId = savedOrder.id)
	}
}
