package com.example.outbox_kafka_hexagonal.adapter.outgoing.persistence

import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Lock
import org.springframework.data.jpa.repository.Query
import jakarta.persistence.LockModeType
import java.util.UUID

interface OutboxEventJpaRepository : JpaRepository<OutboxEventEntity, UUID> {

	/**
	 * PENDING 상태의 이벤트를 오래된 순으로 배치 조회.
	 * PESSIMISTIC_WRITE 로 잠궈서, 여러 인스턴스가 동시에 스케줄러를 돌려도
	 * 같은 행을 중복으로 집어가지 않도록 한다.
	 */
	@Lock(LockModeType.PESSIMISTIC_WRITE)
	@Query(
		"select o from OutboxEventEntity o where o.status = 'PENDING' order by o.createdAt asc"
	)
	fun findPendingBatch(): List<OutboxEventEntity>
}
