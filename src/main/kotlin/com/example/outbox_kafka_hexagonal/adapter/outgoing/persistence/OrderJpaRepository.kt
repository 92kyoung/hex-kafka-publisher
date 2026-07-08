package com.example.outbox_kafka_hexagonal.adapter.outgoing.persistence

import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

interface OrderJpaRepository : JpaRepository<OrderJpaEntity, UUID>
