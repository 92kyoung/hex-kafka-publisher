package com.example.outbox_kafka_hexagonal.adapter.outgoing.event

import com.example.outbox_kafka_hexagonal.adapter.outgoing.persistence.OutboxEventEntity
import com.example.outbox_kafka_hexagonal.adapter.outgoing.persistence.OutboxEventJpaRepository
import com.example.outbox_kafka_hexagonal.application.port.outgoing.PublishEventPort
import com.example.outbox_kafka_hexagonal.domain.OrderCreatedEvent
import tools.jackson.databind.ObjectMapper
import org.springframework.stereotype.Component

/**
 * PublishEventPort 의 구현체.
 *
 * 주의: 이름은 "Publisher" 지만 여기서 Kafka를 호출하지 않는다!
 * 도메인 트랜잭션과 같은 트랜잭션 안에서 outbox_events 테이블에 INSERT 하는 것이 전부다.
 * (OrderService.createOrder() 의 @Transactional 범위 안에서 호출되기 때문에
 *  order 저장과 outbox 저장은 원자적으로 커밋되거나 함께 롤백된다.)
 *
 * 실제 Kafka 전송은 OutboxRelayScheduler(별도 컴포넌트, 별도 트랜잭션)가 담당한다.
 */
@Component
class OutboxEventPublisherAdapter(
	private val outboxEventJpaRepository: OutboxEventJpaRepository,
	private val objectMapper: ObjectMapper,
) : PublishEventPort {

	override fun publishOrderCreated(event: OrderCreatedEvent) {
		val outboxEvent = OutboxEventEntity(
			aggregateId = event.orderId.toString(),
			eventType = OrderCreatedEvent.EVENT_TYPE,
			topic = "order.created",
			payload = objectMapper.writeValueAsString(event),
		)
		outboxEventJpaRepository.save(outboxEvent)
	}
}
