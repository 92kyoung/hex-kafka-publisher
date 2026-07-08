package com.example.outbox_kafka_hexagonal.application.port.outgoing

import com.example.outbox_kafka_hexagonal.domain.Order

/**
 * 아웃바운드 포트 (Driven Port).
 * 애플리케이션이 영속성 계층에 무엇을 원하는지만 정의한다. (JPA인지 Mongo인지 모름)
 */
interface SaveOrderPort {
	fun save(order: Order): Order
}
