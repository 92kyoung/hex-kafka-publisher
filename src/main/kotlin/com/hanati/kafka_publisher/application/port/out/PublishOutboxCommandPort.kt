package com.hanati.kafka_publisher.application.port.outgoing

import com.hanati.kafka_publisher.domain.BlockchainOutbox

/**
 * 아웃바운드 포트. "Kafka로 보내라"라는 사실만 계약한다 - 토픽/직렬화는 구현체 책임.
 * 전송 실패 시 예외를 던지는 것으로 실패를 알린다.
 */
interface PublishOutboxCommandPort {
	fun publish(outbox: BlockchainOutbox)
}
