package com.example.outbox_kafka_hexagonal.adapter.outgoing.kafka

import com.example.outbox_kafka_hexagonal.adapter.outgoing.persistence.OutboxEventEntity
import com.example.outbox_kafka_hexagonal.adapter.outgoing.persistence.OutboxEventJpaRepository
import com.example.outbox_kafka_hexagonal.adapter.outgoing.persistence.OutboxStatus
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional
import java.time.Instant

/**
 * 진짜 "Kafka Publisher" 는 여기다.
 *
 * 일정 주기로 outbox_events 테이블의 PENDING 행을 읽어서 KafkaTemplate 으로 실제 전송하고,
 * 성공하면 SENT로, 실패하면 재시도 카운트를 올리고 다음 주기에 다시 시도한다.
 *
 * 이렇게 "저장"과 "전송"을 분리하면:
 *  - 도메인 트랜잭션은 Kafka 가용성과 무관하게 항상 커밋 성공 여부만 신경쓰면 된다.
 *  - Kafka가 잠시 죽어도 이벤트가 유실되지 않고 outbox에 쌓여있다가 나중에 재전송된다.
 */
@Component
class OutboxRelayScheduler(
	private val outboxEventJpaRepository: OutboxEventJpaRepository,
	private val kafkaTemplate: KafkaTemplate<String, String>,
) {
	private val log = LoggerFactory.getLogger(javaClass)

	@Scheduled(fixedDelay = 3000)
	@Transactional
	fun relayPendingEvents() {
		val pendingEvents = outboxEventJpaRepository.findPendingBatch()
		if (pendingEvents.isEmpty()) return

		log.info("아웃박스 릴레이 시작: {}건", pendingEvents.size)

		pendingEvents.forEach { event -> publishToKafka(event) }
	}

	private fun publishToKafka(event: OutboxEventEntity) {
		try {
			// key = aggregateId 로 지정해서 같은 주문의 이벤트는 같은 파티션에 순서대로 들어가도록 함
			kafkaTemplate.send(event.topic, event.aggregateId, event.payload).get()

			event.status = OutboxStatus.SENT
			event.sentAt = Instant.now()
			log.info("이벤트 발행 성공: eventId={}, topic={}", event.id, event.topic)
		} catch (ex: Exception) {
			event.retryCount += 1
			if (event.retryCount >= MAX_RETRY) {
				event.status = OutboxStatus.FAILED
				log.error("이벤트 발행 최종 실패, FAILED 처리: eventId={}", event.id, ex)
			} else {
				log.warn("이벤트 발행 실패, 재시도 예정({}회): eventId={}", event.retryCount, event.id, ex)
			}
		} finally {
			outboxEventJpaRepository.save(event)
		}
	}

	companion object {
		private const val MAX_RETRY = 5
	}
}
