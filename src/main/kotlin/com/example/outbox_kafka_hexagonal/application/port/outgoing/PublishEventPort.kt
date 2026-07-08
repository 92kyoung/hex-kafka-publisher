package com.example.outbox_kafka_hexagonal.application.port.outgoing

import com.example.outbox_kafka_hexagonal.domain.OrderCreatedEvent

/**
 * 아웃바운드 포트 (Driving 관점에서 보면 "이벤트 발행 요청").
 *
 * 중요: 이 포트는 "Kafka로 보내라"가 아니라 "이 이벤트가 반드시(reliably) 발행되도록 해달라"는
 * 의미의 계약이다. 애플리케이션 서비스는 이 요청이 내부적으로
 *  1) DB 아웃박스 테이블에 저장되는지
 *  2) 별도 릴레이가 실제 Kafka로 보내는지
 * 를 전혀 알 필요가 없다.
 *
 * 구현체는 adapter/outgoing/event/OutboxEventPublisherAdapter 이며,
 * 이 구현체는 Kafka를 호출하지 않고 같은 트랜잭션 안에서 outbox 테이블에 INSERT만 한다.
 * 실제 Kafka 전송은 adapter/outgoing/kafka/OutboxRelayScheduler 가 별도로 담당한다.
 */
interface PublishEventPort {
	fun publishOrderCreated(event: OrderCreatedEvent)
}
