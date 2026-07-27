package com.hanati.publisher.domain

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import java.time.OffsetDateTime

class BlockchainOutboxTest {

	private fun newOutbox(retryCount: Int = 0): BlockchainOutbox =
		BlockchainOutbox(
			id = 1L,
			aggregateId = "eid-1",
			commandType = "SETTLE",
			status = OutboxStatus.PROCESSING,
			retryCount = retryCount,
		)

	@Nested
	@DisplayName("생성 검증")
	inner class Validation {

		@Test
		fun `aggregateId가 blank면 예외`() {
			assertThatThrownBy { newOutbox().copy(aggregateId = " ") }
				.isInstanceOf(IllegalArgumentException::class.java)
		}

		@Test
		fun `commandType이 blank면 예외`() {
			assertThatThrownBy { newOutbox().copy(commandType = "") }
				.isInstanceOf(IllegalArgumentException::class.java)
		}
	}

	@Nested
	@DisplayName("markDone")
	inner class MarkDone {

		@Test
		fun `상태를 DONE으로 바꾸고 processedAt을 기록한다`() {
			val now = OffsetDateTime.now()

			val result = newOutbox().markDone(now)

			assertThat(result.status).isEqualTo(OutboxStatus.DONE)
			assertThat(result.processedAt).isEqualTo(now)
		}
	}

	@Nested
	@DisplayName("markRetryOrFailed")
	inner class MarkRetryOrFailed {

		@Test
		fun `아직 maxRetry 미만이면 PENDING으로 되돌리고 retryCount만 증가시킨다`() {
			val outbox = newOutbox(retryCount = 0)

			val result = outbox.markRetryOrFailed(OffsetDateTime.now(), maxRetry = 5)

			assertThat(result.status).isEqualTo(OutboxStatus.PENDING)
			assertThat(result.retryCount).isEqualTo(1)
			assertThat(result.processedAt).isNull()
		}

		@Test
		fun `retryCount가 누적되다가 maxRetry 직전까지는 계속 PENDING이다`() {
			val outbox = newOutbox(retryCount = 3)

			val result = outbox.markRetryOrFailed(OffsetDateTime.now(), maxRetry = 5)

			assertThat(result.status).isEqualTo(OutboxStatus.PENDING)
			assertThat(result.retryCount).isEqualTo(4)
		}

		@Test
		fun `nextRetryCount가 maxRetry에 도달하면 FAILED로 확정하고 processedAt을 기록한다`() {
			val outbox = newOutbox(retryCount = 4)
			val now = OffsetDateTime.now()

			val result = outbox.markRetryOrFailed(now, maxRetry = 5)

			assertThat(result.status).isEqualTo(OutboxStatus.FAILED)
			assertThat(result.retryCount).isEqualTo(5)
			assertThat(result.processedAt).isEqualTo(now)
		}

		@Test
		fun `maxRetry가 1이면 첫 실패에 바로 FAILED로 처리된다`() {
			val outbox = newOutbox(retryCount = 0)

			val result = outbox.markRetryOrFailed(OffsetDateTime.now(), maxRetry = 1)

			assertThat(result.status).isEqualTo(OutboxStatus.FAILED)
			assertThat(result.retryCount).isEqualTo(1)
		}
	}
}
