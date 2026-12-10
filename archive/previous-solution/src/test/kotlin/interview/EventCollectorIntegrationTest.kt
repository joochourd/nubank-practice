package interview

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicReference

@Timeout(15)
class EventCollectorIntegrationTest {
    @Test
    fun `two producers and multiple consumers run together through the full pipeline`() {
        EventCollector(clock = MutableClock()).use { collector ->
            withPool(6) { pool ->
                val start = CyclicBarrier(7)
                val processed = ConcurrentHashMap.newKeySet<String>()
                val producers = (1..2).map { producer ->
                    pool.submit {
                        start.await(5, SECONDS)
                        repeat(60) { collector.publish(Event("P$producer-$it", "payload")) }
                    }
                }
                val consumers = (1..4).map { consumer ->
                    pool.submit {
                        start.await(5, SECONDS)
                        repeat(30) {
                            val reservation = checkNotNull(collector.claim("C$consumer", Duration.ofSeconds(2)))
                            assertTrue(processed.add(reservation.event.txnId))
                            assertTrue(collector.acknowledge(reservation.event.txnId, reservation.token))
                        }
                    }
                }
                start.await(5, SECONDS)
                (producers + consumers).forEach { it.get(5, SECONDS) }
                assertEquals(120, processed.size)
                assertNull(collector.claim("observer"))
            }
        }
    }

    @Test
    fun `scheduled recovery wakes consumer and complete flow preserves validity and tokens`() {
        val clock = MutableClock()
        EventCollector(
            capacity = 2,
            clock = clock,
            eventValidity = Duration.ofSeconds(60),
            leaseDuration = Duration.ofSeconds(10),
            recoveryInterval = Duration.ofMillis(10),
        ).use { collector ->
            withPool(2) { pool ->
                val publish = CountDownLatch(1)
                val producers = (1..2).map { id ->
                    pool.submit {
                        assertTrue(publish.await(5, SECONDS))
                        collector.publish(Event("E$id", "payload"))
                    }
                }
                publish.countDown()
                producers.forEach { it.get(5, SECONDS) }

                val failed = pool.submit<Reservation> { checkNotNull(collector.claim("failed")) }.get(5, SECONDS)
                pool.submit {
                    val success = checkNotNull(collector.claim("healthy"))
                    assertTrue(collector.acknowledge(success.event.txnId, success.token))
                }.get(5, SECONDS)

                val enteredClaim = CountDownLatch(1)
                val waitingThread = AtomicReference<Thread>()
                clock.onRead = {
                    if (Thread.currentThread() === waitingThread.get()) enteredClaim.countDown()
                }
                val retry = pool.submit<Reservation?> {
                    waitingThread.set(Thread.currentThread())
                    collector.claim("replacement", Duration.ofSeconds(10))
                }
                // The claimant has read the old time under the lock, so it cannot recover
                // on entry. Only scheduled recovery can wake it before its 10s timeout.
                assertTrue(enteredClaim.await(5, SECONDS))
                clock.advance(Duration.ofSeconds(10))
                val recovered = checkNotNull(retry.get(5, SECONDS))
                clock.onRead = null
                assertEquals(failed.event, recovered.event)
                assertEquals(failed.publishedAt, recovered.publishedAt)
                assertNotEquals(failed.token, recovered.token)
                assertFalse(collector.acknowledge(failed.event.txnId, failed.token))
                assertTrue(collector.acknowledge(recovered.event.txnId, recovered.token))

                collector.publish(Event("expire", "pending"))
                clock.advance(Duration.ofSeconds(60))
                assertNull(collector.claim("healthy"))
                collector.publish(Event("final", "capacity released"))
                val final = checkNotNull(collector.claim("healthy"))
                assertTrue(collector.acknowledge(final.event.txnId, final.token))
            }
        }
    }
}
