package com.hanati.publisher.application.service

import com.hanati.publisher.application.port.outgoing.OutboxCommandPersistencePort
import com.hanati.publisher.application.port.outgoing.PublishOutboxCommandPort
import com.hanati.publisher.domain.BlockchainOutbox
import com.hanati.publisher.domain.OutboxStatus
import io.micrometer.tracing.test.simple.SimpleTracer
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.doThrow
import org.mockito.kotlin.mock
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.verifyNoMoreInteractions
import org.mockito.kotlin.whenever

class OutboxRelayServiceTest {

	private lateinit var persistencePort: OutboxCommandPersistencePort
	private lateinit var publishPort: PublishOutboxCommandPort

	@BeforeEach
	fun setUp() {
		persistencePort = mock()
		publishPort = mock()
	}

	private fun service(maxRetry: Int = 5): OutboxRelayService =
		OutboxRelayService(
			outboxCommandPersistencePort = persistencePort,
			publishOutboxCommandPort = publishPort,
			tracer = SimpleTracer(),
			batchSize = 100,
			maxRetry = maxRetry,
		)

	private fun outbox(id: Long, retryCount: Int = 0): BlockchainOutbox =
		BlockchainOutbox(id = id, aggregateId = "eid-$id", commandType = "SETTLE", retryCount = retryCount)

	@Test
	fun `claim된 행이 없으면 publish나 save를 호출하지 않는다`() {
		whenever(persistencePort.claimPendingBatch(100)).thenReturn(emptyList())

		service().relayPendingCommands()

		verify(persistencePort).claimPendingBatch(100)
		verifyNoMoreInteractions(persistencePort)
		verifyNoMoreInteractions(publishPort)
	}

	@Test
	fun `publish에 성공하면 DONE으로 저장한다`() {
		val target = outbox(id = 1L)
		whenever(persistencePort.claimPendingBatch(100)).thenReturn(listOf(target))

		service().relayPendingCommands()

		val captor = argumentCaptor<BlockchainOutbox>()
		verify(persistencePort).save(captor.capture())
		assertThat(captor.firstValue.id).isEqualTo(1L)
		assertThat(captor.firstValue.status).isEqualTo(OutboxStatus.DONE)
	}

	@Test
	fun `publish에 실패하고 아직 재시도 여유가 있으면 PENDING으로 되돌리고 retryCount를 올린다`() {
		val target = outbox(id = 2L, retryCount = 1)
		whenever(persistencePort.claimPendingBatch(100)).thenReturn(listOf(target))
		doThrow(RuntimeException("kafka down")).whenever(publishPort).publish(target)

		service(maxRetry = 5).relayPendingCommands()

		val captor = argumentCaptor<BlockchainOutbox>()
		verify(persistencePort).save(captor.capture())
		assertThat(captor.firstValue.status).isEqualTo(OutboxStatus.PENDING)
		assertThat(captor.firstValue.retryCount).isEqualTo(2)
	}

	@Test
	fun `publish 실패가 maxRetry에 도달하면 FAILED로 저장한다`() {
		val target = outbox(id = 3L, retryCount = 4)
		whenever(persistencePort.claimPendingBatch(100)).thenReturn(listOf(target))
		doThrow(RuntimeException("kafka down")).whenever(publishPort).publish(target)

		service(maxRetry = 5).relayPendingCommands()

		val captor = argumentCaptor<BlockchainOutbox>()
		verify(persistencePort).save(captor.capture())
		assertThat(captor.firstValue.status).isEqualTo(OutboxStatus.FAILED)
		assertThat(captor.firstValue.retryCount).isEqualTo(5)
	}

	@Test
	fun `한 건이 publish에 실패해도 나머지 건 처리는 계속된다`() {
		val fail = outbox(id = 10L)
		val ok = outbox(id = 11L)
		whenever(persistencePort.claimPendingBatch(100)).thenReturn(listOf(fail, ok))
		doThrow(RuntimeException("boom")).whenever(publishPort).publish(fail)

		service().relayPendingCommands()

		verify(publishPort).publish(fail)
		verify(publishPort).publish(ok)

		val captor = argumentCaptor<BlockchainOutbox>()
		verify(persistencePort, times(2)).save(captor.capture())
		val saved = captor.allValues.associateBy { it.id }
		assertThat(saved.getValue(10L).status).isEqualTo(OutboxStatus.PENDING)
		assertThat(saved.getValue(11L).status).isEqualTo(OutboxStatus.DONE)
	}
}
