package com.example.outbox_kafka_hexagonal.adapter.incoming.web

import com.example.outbox_kafka_hexagonal.application.port.incoming.CreateOrderCommand
import com.example.outbox_kafka_hexagonal.application.port.incoming.CreateOrderUseCase
import jakarta.validation.Valid
import jakarta.validation.constraints.DecimalMin
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotBlank
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import java.math.BigDecimal
import java.util.UUID

@RestController
@RequestMapping("/api/orders")
class OrderController(
	private val createOrderUseCase: CreateOrderUseCase,
) {

	@PostMapping
	fun createOrder(@Valid @RequestBody request: CreateOrderRequest): ResponseEntity<CreateOrderResponse> {
		val result = createOrderUseCase.createOrder(
			CreateOrderCommand(
				productName = request.productName,
				quantity = request.quantity,
				price = request.price,
			)
		)
		return ResponseEntity.status(HttpStatus.CREATED)
			.body(CreateOrderResponse(orderId = result.orderId))
	}
}

data class CreateOrderRequest(
	@field:NotBlank
	val productName: String,
	@field:Min(1)
	val quantity: Int,
	@field:DecimalMin(value = "0.0", inclusive = true)
	val price: BigDecimal,
)

data class CreateOrderResponse(
	val orderId: UUID,
)
