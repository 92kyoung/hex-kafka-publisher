package com.hanati.kafka_publisher.adapter.outgoing.kafka

import com.hanati.kafka_publisher.application.port.outgoing.PublishOutboxCommandPort
import com.hanati.kafka_publisher.domain.BlockchainOutbox
import org.springframework.beans.factory.annotation.Value
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component
import tools.jackson.databind.ObjectMapper
import java.time.OffsetDateTime

/**
 * PublishOutboxCommandPort의 구현체.
 *
 * TMGR_BLOCKCHAIN_OUTBOX는 payload를 갖지 않으므로(Consumer가 aggregateId로 remittance를
 * 조회해서 실행 인자를 구성) Kafka 메시지에는 명령을 식별할 최소 정보만 담는다.
 * key는 aggregateId로 지정해서 같은 대상(eid)에 대한 명령은 같은 파티션에 순서대로 들어가도록 한다.
 */
@Component
class OutboxKafkaPublisherAdapter(
	private val kafkaTemplate: KafkaTemplate<String, String>,
	private val objectMapper: ObjectMapper,
	@Value("\${outbox.relay.topic:onchain.outbox.command}") private val topic: String,
) : PublishOutboxCommandPort {

	override fun publish(outbox: BlockchainOutbox) {
		val message = OutboxCommandMessage(
			outboxId = outbox.id,
			aggregateId = outbox.aggregateId,
			commandType = outbox.commandType,
			occurredAt = OffsetDateTime.now(),
		)
		val payload = objectMapper.writeValueAsString(message)

		kafkaTemplate.send(topic, outbox.aggregateId, payload).get()
	}
}

data class OutboxCommandMessage(
	val outboxId: Long?,
	val aggregateId: String,
	val commandType: String,
	val occurredAt: OffsetDateTime,
)
