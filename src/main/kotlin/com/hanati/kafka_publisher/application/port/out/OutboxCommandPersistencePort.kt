package com.hanati.kafka_publisher.application.port.outgoing

import com.hanati.kafka_publisher.domain.BlockchainOutbox

/**
 * 아웃바운드 포트 (Driven Port).
 * TMGR_BLOCKCHAIN_OUTBOX 테이블에 대한 영속성 요구사항만 정의한다. (JPA인지 아닌지 모름)
 */
interface OutboxCommandPersistencePort {

	/**
	 * PENDING 행 중 오래된 순으로 최대 limit개를 PROCESSING으로 선점(claim)하고,
	 * 선점에 성공한 행들을 반환한다. 여러 인스턴스가 동시에 폴링해도 같은 행이 중복으로
	 * 집히지 않아야 한다.
	 */
	fun claimPendingBatch(limit: Int): List<BlockchainOutbox>

	fun save(outbox: BlockchainOutbox)
}
