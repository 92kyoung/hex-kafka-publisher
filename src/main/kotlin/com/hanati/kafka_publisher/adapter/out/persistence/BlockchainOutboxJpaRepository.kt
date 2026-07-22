package com.hanati.kafka_publisher.adapter.outgoing.persistence

import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param

interface BlockchainOutboxJpaRepository : JpaRepository<BlockchainOutboxJpaEntity, Long> {

	/**
	 * PENDING 행 중 오래된 순으로 limit개를 PROCESSING으로 선점(claim)하고 선점된 행을 반환한다.
	 *
	 * FOR UPDATE SKIP LOCKED로 여러 인스턴스가 동시에 폴링해도 같은 행을 중복으로
	 * 집어가지 않는다. UPDATE ... RETURNING(PostgreSQL 전용 문법)을 그대로 결과로 매핑하기
	 * 위해 일부러 @Modifying을 붙이지 않았다 - @Modifying을 붙이면 executeUpdate()로 실행되어
	 * RETURNING 결과를 엔티티로 매핑할 수 없다. 반드시 쓰기 트랜잭션 안에서 호출해야 한다.
	 */
	@Query(
		value = """
			UPDATE {h-schema}tmgr_blockchain_outbox
			SET status = 'PROCESSING'
			WHERE id IN (
				SELECT id FROM {h-schema}tmgr_blockchain_outbox
				WHERE status = 'PENDING'
				ORDER BY created_at ASC
				LIMIT :limit
				FOR UPDATE SKIP LOCKED
			)
			RETURNING *
		""",
		nativeQuery = true,
	)
	fun claimPendingBatch(@Param("limit") limit: Int): List<BlockchainOutboxJpaEntity>
}
