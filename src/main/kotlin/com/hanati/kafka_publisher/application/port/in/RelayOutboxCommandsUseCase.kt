package com.hanati.kafka_publisher.application.port.incoming

/**
 * 인바운드 포트 (Driving Port).
 * "PENDING 상태의 아웃박스 명령을 폴링해서 Kafka로 릴레이하라"는 요청을 표현한다.
 */
interface RelayOutboxCommandsUseCase {
	fun relayPendingCommands()
}
