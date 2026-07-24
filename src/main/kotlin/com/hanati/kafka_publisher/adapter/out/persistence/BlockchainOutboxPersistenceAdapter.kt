package com.hanati.publisher.adapter.outgoing.persistence

import com.hanati.publisher.application.port.outgoing.OutboxCommandPersistencePort
import com.hanati.publisher.domain.BlockchainOutbox
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional

@Component
class BlockchainOutboxPersistenceAdapter(
	private val blockchainOutboxJpaRepository: BlockchainOutboxJpaRepository,
) : OutboxCommandPersistencePort {

	@Transactional
	override fun claimPendingBatch(limit: Int): List<BlockchainOutbox> =
		blockchainOutboxJpaRepository.claimPendingBatch(limit).map { it.toDomain() }

	@Transactional
	override fun save(outbox: BlockchainOutbox) {
		blockchainOutboxJpaRepository.save(BlockchainOutboxJpaEntity.fromDomain(outbox))
	}
}
