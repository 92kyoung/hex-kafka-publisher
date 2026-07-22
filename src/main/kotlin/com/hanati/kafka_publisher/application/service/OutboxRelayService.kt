package com.hanati.kafka_publisher.application.service

import com.hanati.kafka_publisher.application.port.incoming.RelayOutboxCommandsUseCase
import com.hanati.kafka_publisher.application.port.outgoing.OutboxCommandPersistencePort
import com.hanati.kafka_publisher.application.port.outgoing.PublishOutboxCommandPort
import com.hanati.kafka_publisher.domain.BlockchainOutbox
import com.hanati.kafka_publisher.domain.OutboxStatus
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import java.time.OffsetDateTime

@Service
class OutboxRelayService(
	private val outboxCommandPersistencePort: OutboxCommandPersistencePort,
	private val publishOutboxCommandPort: PublishOutboxCommandPort,
	@Value("\${outbox.relay.batch-size:100}") private val batchSize: Int,
	@Value("\${outbox.relay.max-retry:5}") private val maxRetry: Int,
) : RelayOutboxCommandsUseCase {

	private val log = LoggerFactory.getLogger(javaClass)

	/**
	 * 1) PENDING 행을 PROCESSING으로 선점 (짧은 트랜잭션 - DB 락은 여기서만 잡힌다)
	 * 2) 선점한 행마다 Kafka 전송 시도 (트랜잭션 밖 - 네트워크 호출 중에 락을 들고 있지 않기 위함)
	 * 3) 성공하면 DONE, 실패하면 재시도 카운트를 올려 PENDING(재시도) 또는 FAILED(최종 실패)로 저장
	 */
	override fun relayPendingCommands() {
		val claimed = outboxCommandPersistencePort.claimPendingBatch(batchSize)
		if (claimed.isEmpty()) return

		log.info("아웃박스 릴레이 시작: {}건", claimed.size)
		claimed.forEach { outbox -> relayOne(outbox) }
	}

	private fun relayOne(outbox: BlockchainOutbox) {
		try {
			publishOutboxCommandPort.publish(outbox)
			outboxCommandPersistencePort.save(outbox.markDone(OffsetDateTime.now()))
			log.info(
				"아웃박스 명령 발행 성공: id={}, aggregateId={}, commandType={}",
				outbox.id, outbox.aggregateId, outbox.commandType,
			)
		} catch (ex: Exception) {
			val updated = outbox.markRetryOrFailed(OffsetDateTime.now(), maxRetry)
			outboxCommandPersistencePort.save(updated)
			if (updated.status == OutboxStatus.FAILED) {
				log.error(
					"아웃박스 명령 발행 최종 실패, FAILED 처리: id={}, aggregateId={}",
					outbox.id, outbox.aggregateId, ex,
				)
			} else {
				log.warn(
					"아웃박스 명령 발행 실패, 재시도 예정({}회): id={}, aggregateId={}",
					updated.retryCount, outbox.id, outbox.aggregateId, ex,
				)
			}
		}
	}
}
