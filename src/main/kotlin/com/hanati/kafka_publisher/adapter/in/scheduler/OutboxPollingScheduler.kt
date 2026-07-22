package com.hanati.kafka_publisher.adapter.incoming.scheduler

import com.hanati.kafka_publisher.application.port.incoming.RelayOutboxCommandsUseCase
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component

/**
 * 인바운드 어댑터 (Driving Adapter).
 * 웹 요청 대신 "시간"이 트리거가 되어 RelayOutboxCommandsUseCase를 호출한다.
 */
@Component
class OutboxPollingScheduler(
	private val relayOutboxCommandsUseCase: RelayOutboxCommandsUseCase,
) {

	@Scheduled(fixedDelayString = "\${outbox.relay.poll-interval-ms:3000}")
	fun poll() {
		relayOutboxCommandsUseCase.relayPendingCommands()
	}
}
