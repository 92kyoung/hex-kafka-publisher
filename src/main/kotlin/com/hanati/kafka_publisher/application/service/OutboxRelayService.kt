package com.hanati.publisher.application.service

import com.hanati.publisher.application.port.incoming.RelayOutboxCommandsUseCase
import com.hanati.publisher.application.port.outgoing.OutboxCommandPersistencePort
import com.hanati.publisher.application.port.outgoing.PublishOutboxCommandPort
import com.hanati.publisher.domain.BlockchainOutbox
import com.hanati.publisher.domain.OutboxStatus
import io.micrometer.tracing.Tracer
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import java.time.OffsetDateTime

@Service
class OutboxRelayService(
	private val outboxCommandPersistencePort: OutboxCommandPersistencePort,
	private val publishOutboxCommandPort: PublishOutboxCommandPort,
	private val tracer: Tracer,
	@Value("\${outbox.relay.batch-size:100}") private val batchSize: Int,
	@Value("\${outbox.relay.max-retry:5}") private val maxRetry: Int,
) : RelayOutboxCommandsUseCase {

	private val log = LoggerFactory.getLogger(javaClass)

	/**
	 * 1) PENDING 행을 PROCESSING으로 선점 (짧은 트랜잭션 - DB 락은 여기서만 잡힌다)
	 * 2) 선점한 행마다 Kafka 전송 시도 (트랜잭션 밖 - 네트워크 호출 중에 락을 들고 있지 않기 위함)
	 * 3) 성공하면 DONE, 실패하면 재시도 카운트를 올려 PENDING(재시도) 또는 FAILED(최종 실패)로 저장
	 *
	 * 배치 전체를 span 하나로 감싸고, 행마다 자식 span을 하나씩 붙인다 - 로그에 찍히는
	 * traceId로 "이번 폴링에서 무슨 일이 있었는지"를, spanId로 "이 행은 어떻게 됐는지"를 grep할 수 있다.
	 */
	override fun relayPendingCommands() {
		val claimed = outboxCommandPersistencePort.claimPendingBatch(batchSize)
		if (claimed.isEmpty()) return

		val batchSpan = tracer.nextSpan()
			.name("outbox.relay.batch")
			.tag("outbox.batchSize", claimed.size.toString())
			.start()
		tracer.withSpan(batchSpan).use {
			log.info("아웃박스 릴레이 시작: {}건", claimed.size)
			claimed.forEach { outbox -> relayOne(outbox) }
		}
		batchSpan.end()
	}

	private fun relayOne(outbox: BlockchainOutbox) {
		val span = tracer.nextSpan()
			.name("outbox.relay.one")
			.tag("outbox.id", outbox.id.toString())
			.tag("outbox.aggregateId", outbox.aggregateId)
			.tag("outbox.commandType", outbox.commandType)
			.start()
		tracer.withSpan(span).use {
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
		span.end()
	}
}
