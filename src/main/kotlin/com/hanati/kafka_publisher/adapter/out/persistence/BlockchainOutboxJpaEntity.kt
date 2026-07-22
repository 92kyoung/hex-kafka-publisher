package com.hanati.kafka_publisher.adapter.outgoing.persistence

import com.hanati.kafka_publisher.domain.BlockchainOutbox
import com.hanati.kafka_publisher.domain.OutboxStatus
import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import jakarta.persistence.UniqueConstraint
import java.time.OffsetDateTime

/**
 * TMGR_BLOCKCHAIN_OUTBOX 테이블 매핑. 이 테이블은 다른 프로세스가 명령을 INSERT하는
 * 외부 관리 테이블이므로 payload를 갖지 않는다 - Consumer가 aggregateId(eid)로
 * remittance를 조회해서 실행 인자를 구성한다.
 */
@Entity
@Table(
	name = "tmgr_blockchain_outbox",
	uniqueConstraints = [
		UniqueConstraint(name = "uq_outbox_command", columnNames = ["aggregate_id", "command_type"]),
	],
)
class BlockchainOutboxJpaEntity(
	@Id
	@GeneratedValue(strategy = GenerationType.IDENTITY)
	@Column(name = "id")
	val id: Long? = null,

	@Column(name = "aggregate_id", nullable = false, length = 64)
	val aggregateId: String,

	@Column(name = "command_type", nullable = false, length = 32)
	val commandType: String,

	@Enumerated(EnumType.STRING)
	@Column(name = "status", nullable = false, length = 16)
	var status: OutboxStatus = OutboxStatus.PENDING,

	@Column(name = "retry_count", nullable = false)
	var retryCount: Int = 0,

	@Column(name = "created_at", nullable = false)
	val createdAt: OffsetDateTime = OffsetDateTime.now(),

	@Column(name = "processed_at")
	var processedAt: OffsetDateTime? = null,
) {
	fun toDomain(): BlockchainOutbox = BlockchainOutbox(
		id = id,
		aggregateId = aggregateId,
		commandType = commandType,
		status = status,
		retryCount = retryCount,
		createdAt = createdAt,
		processedAt = processedAt,
	)

	companion object {
		fun fromDomain(outbox: BlockchainOutbox): BlockchainOutboxJpaEntity = BlockchainOutboxJpaEntity(
			id = outbox.id,
			aggregateId = outbox.aggregateId,
			commandType = outbox.commandType,
			status = outbox.status,
			retryCount = outbox.retryCount,
			createdAt = outbox.createdAt ?: OffsetDateTime.now(),
			processedAt = outbox.processedAt,
		)
	}
}
