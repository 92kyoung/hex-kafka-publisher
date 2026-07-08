package com.example.outbox_kafka_hexagonal.application.port.incoming

import java.math.BigDecimal
import java.util.UUID

/**
 * 인바운드 포트 (Driving Port).
 * 외부(웹 컨트롤러 등)가 애플리케이션에 무엇을 요청할 수 있는지를 정의한다.
 */
interface CreateOrderUseCase {
	fun createOrder(command: CreateOrderCommand): CreateOrderResult
}

data class CreateOrderCommand(
	val productName: String,
	val quantity: Int,
	val price: BigDecimal,
)

data class CreateOrderResult(
	val orderId: UUID,
)
