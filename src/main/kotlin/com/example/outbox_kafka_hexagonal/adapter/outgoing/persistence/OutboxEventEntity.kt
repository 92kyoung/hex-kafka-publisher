package com.example.outbox_kafka_hexagonal.adapter.outgoing.persistence

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Lob
import jakarta.persistence.Table
import java.time.Instant
import java.util.UUID

/**
 * 아웃박스 테이블. 도메인 트랜잭션과 같은 DB, 같은 트랜잭션 안에서 INSERT 된다.
 * status = PENDING 인 행들을 OutboxRelayScheduler 가 폴링해서 Kafka로 실제 전송한다.
 */
@Entity
@Table(name = "outbox_events")
class OutboxEventEntity(
	@Id
	val id: UUID = UUID.randomUUID(),

	@Column(nullable = false)
	val aggregateId: String,

	@Column(nullable = false)
	val eventType: String,

	@Column(nullable = false)
	val topic: String,

	@Lob
	@Column(nullable = false)
	val payload: String,

	@Enumerated(EnumType.STRING)
	@Column(nullable = false)
	var status: OutboxStatus = OutboxStatus.PENDING,

	@Column(nullable = false)
	val createdAt: Instant = Instant.now(),

	var sentAt: Instant? = null,

	@Column(nullable = false)
	var retryCount: Int = 0,
)

enum class OutboxStatus {
	PENDING,
	SENT,
	FAILED,
}
