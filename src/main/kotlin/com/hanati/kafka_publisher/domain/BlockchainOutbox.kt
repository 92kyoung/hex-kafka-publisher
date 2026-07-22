package com.hanati.kafka_publisher.domain

import java.time.OffsetDateTime

/**
 * 순수 도메인 모델. Spring, JPA 어노테이션에 의존하지 않는다.
 * TMGR_BLOCKCHAIN_OUTBOX 테이블에 대응하며, payload는 갖지 않는다 -
 * Consumer가 aggregateId(eid)로 remittance를 조회해서 실행 인자를 구성하기 때문이다.
 */
data class BlockchainOutbox(
	val id: Long? = null,
	val aggregateId: String,
	val commandType: String,
	val status: OutboxStatus = OutboxStatus.PENDING,
	val retryCount: Int = 0,
	val createdAt: OffsetDateTime? = null,
	val processedAt: OffsetDateTime? = null,
) {
	init {
		require(aggregateId.isNotBlank()) { "aggregateId는 비어있을 수 없습니다." }
		require(commandType.isNotBlank()) { "commandType은 비어있을 수 없습니다." }
	}

	fun markDone(processedAt: OffsetDateTime): BlockchainOutbox =
		copy(status = OutboxStatus.DONE, processedAt = processedAt)

	/**
	 * 재시도 횟수를 올리고, maxRetry에 도달했으면 최종 FAILED로,
	 * 아직 여유가 있으면 다음 폴링에서 다시 집어가도록 PENDING으로 되돌린다.
	 */
	fun markRetryOrFailed(processedAt: OffsetDateTime, maxRetry: Int): BlockchainOutbox {
		val nextRetryCount = retryCount + 1
		return if (nextRetryCount >= maxRetry) {
			copy(status = OutboxStatus.FAILED, retryCount = nextRetryCount, processedAt = processedAt)
		} else {
			copy(status = OutboxStatus.PENDING, retryCount = nextRetryCount)
		}
	}
}

enum class OutboxStatus {
	PENDING,
	PROCESSING,
	DONE,
	FAILED,
}
