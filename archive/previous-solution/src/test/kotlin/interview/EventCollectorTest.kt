package interview

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.atomic.AtomicReference

@Timeout(15)
class EventCollectorTest {
    private val clock = MutableClock()

    @Test
    fun `published event can be claimed with publication time and unique token`() {
        EventCollector(clock = clock).use { collector ->
            val event = Event("E1", "hello")
            collector.publish(event)
            val claim = checkNotNull(collector.claim("C1"))
            assertEquals(event, claim.event)
            assertEquals(clock.instant(), claim.publishedAt)
            assertEquals("C1", claim.consumerId)
            assertNull(collector.claim("C2"))
            collector.publish(Event("E2", "another"))
            assertNotEquals(claim.token, checkNotNull(collector.claim("C2")).token)
        }
    }

    @Test
    fun `only matching acknowledgment completes an event and releases capacity`() {
        EventCollector(capacity = 1, clock = clock).use { collector ->
            collector.publish(Event("E1", "hello"))
            val claim = checkNotNull(collector.claim("C1"))
            assertFalse(collector.acknowledge("E1", "wrong-token"))
            assertFalse(collector.acknowledge("unknown", claim.token))
            assertThrows(RejectedExecutionException::class.java) {
                collector.publish(Event("E2", "full"))
            }
            assertTrue(collector.acknowledge("E1", claim.token))
            assertFalse(collector.acknowledge("E1", claim.token))
            assertNull(collector.claim("C2"))
            collector.publish(Event("E2", "accepted"))
            assertEquals("E2", checkNotNull(collector.claim("C2")).event.txnId)
        }
    }

    @Test
    fun `capacity counts both pending and in flight events`() {
        EventCollector(capacity = 2, clock = clock).use { collector ->
            collector.publish(Event("E1", "one"))
            collector.publish(Event("E2", "two"))
            assertThrows(RejectedExecutionException::class.java) {
                collector.publish(Event("E3", "three"))
            }
            collector.claim("C1")
            assertThrows(RejectedExecutionException::class.java) {
                collector.publish(Event("E3", "three"))
            }
        }
    }

    @Test
    fun `lease expires at thirty seconds and recovery preserves publication time and capacity`() {
        EventCollector(capacity = 1, clock = clock).use { collector ->
            collector.publish(Event("E1", "retry"))
            val original = checkNotNull(collector.claim("failed"))
            clock.advance(Duration.ofSeconds(29))
            collector.recoverExpiredLeases()
            assertNull(collector.claim("C2"))
            clock.advance(Duration.ofSeconds(1))
            collector.recoverExpiredLeases()
            collector.recoverExpiredLeases() // Recovery must not enqueue duplicates.
            assertThrows(RejectedExecutionException::class.java) {
                collector.publish(Event("E2", "still full"))
            }
            val retry = checkNotNull(collector.claim("C2"))
            assertEquals(original.event, retry.event)
            assertEquals(original.publishedAt, retry.publishedAt)
            assertNotEquals(original.token, retry.token)
            assertFalse(collector.acknowledge("E1", original.token))
            assertTrue(collector.acknowledge("E1", retry.token))
            assertNull(collector.claim("C3"))
        }
    }

    @Test
    fun `expired acknowledgment is rejected even before scheduled recovery`() {
        EventCollector(clock = clock).use { collector ->
            collector.publish(Event("E1", "hello"))
            val original = checkNotNull(collector.claim("C1"))
            clock.advance(Duration.ofSeconds(30))
            assertFalse(collector.acknowledge("E1", original.token))
            assertNotNull(collector.claim("C2"))
        }
    }

    @Test
    fun `pending events expire exactly ten minutes after publication`() {
        EventCollector(clock = clock).use { collector ->
            collector.publish(Event("old", "expire"))
            clock.advance(Duration.ofMinutes(10))
            collector.publish(Event("new", "valid"))
            assertEquals("new", checkNotNull(collector.claim("C1")).event.txnId)
            assertNull(collector.claim("C2"))
        }
    }

    @Test
    fun `event just before expiration can still be acknowledged`() {
        EventCollector(clock = clock).use { collector ->
            collector.publish(Event("E1", "hello"))
            clock.advance(Duration.ofMinutes(10).minusNanos(1))
            val claim = checkNotNull(collector.claim("C1"))
            assertTrue(collector.acknowledge("E1", claim.token))
        }
    }

    @Test
    fun `expired in flight events are discarded and release capacity`() {
        EventCollector(capacity = 1, clock = clock).use { collector ->
            collector.publish(Event("old", "expire"))
            val original = checkNotNull(collector.claim("failed"))
            clock.advance(Duration.ofMinutes(10))
            collector.recoverExpiredLeases()
            assertNull(collector.claim("C2"))
            assertFalse(collector.acknowledge("old", original.token))
            collector.publish(Event("new", "accepted"))
        }
    }

    @Test
    fun `acknowledgment cannot complete expired event even with a longer lease`() {
        EventCollector(clock = clock, eventValidity = Duration.ofSeconds(5), leaseDuration = Duration.ofSeconds(30)).use { collector ->
            collector.publish(Event("E1", "hello"))
            val claim = checkNotNull(collector.claim("C1"))
            clock.advance(Duration.ofSeconds(5))
            assertFalse(collector.acknowledge("E1", claim.token))
            assertNull(collector.claim("C2"))
        }
    }

    @Test
    fun `publishing removes expired pending events before checking capacity`() {
        EventCollector(capacity = 1, clock = clock).use { collector ->
            collector.publish(Event("old", "expire"))
            clock.advance(Duration.ofMinutes(10))
            assertDoesNotThrow { collector.publish(Event("new", "accepted")) }
        }
    }

    @Test
    fun `repeated retries do not extend event validity`() {
        EventCollector(clock = clock, eventValidity = Duration.ofSeconds(60)).use { collector ->
            collector.publish(Event("E1", "hello"))
            collector.claim("C1")
            clock.advance(Duration.ofSeconds(30))
            collector.recoverExpiredLeases()
            assertNotNull(collector.claim("C2"))
            clock.advance(Duration.ofSeconds(30))
            collector.recoverExpiredLeases()
            assertNull(collector.claim("C3"))
        }
    }
}

internal class MutableClock(
    initial: Instant = Instant.parse("2026-01-01T00:00:00Z"),
    private val zone: ZoneId = ZoneOffset.UTC,
    private val current: AtomicReference<Instant> = AtomicReference(initial),
) : Clock() {
    @Volatile var onRead: (() -> Unit)? = null
    override fun instant(): Instant {
        val snapshot = current.get()
        onRead?.invoke()
        return snapshot
    }
    override fun getZone(): ZoneId = zone
    override fun withZone(zone: ZoneId): Clock = MutableClock(zone = zone, current = current)
    fun advance(duration: Duration) { current.updateAndGet { it.plus(duration) } }
}
