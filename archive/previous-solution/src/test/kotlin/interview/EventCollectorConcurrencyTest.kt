package interview

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicInteger

@Timeout(15)
class EventCollectorConcurrencyTest {
    private val clock = MutableClock()

    @Test
    fun `two concurrent producers publish all events without loss`() {
        EventCollector(clock = clock).use { collector ->
            withPool(2) { pool ->
                val start = CyclicBarrier(3)
                val producers = (1..2).map { producer ->
                    pool.submit {
                        start.await(5, SECONDS)
                        repeat(100) { collector.publish(Event("P$producer-$it", "payload")) }
                    }
                }
                start.await(5, SECONDS)
                producers.forEach { it.get(5, SECONDS) }
                val ids = mutableSetOf<String>()
                repeat(200) {
                    val reservation = checkNotNull(collector.claim("C1"))
                    assertTrue(ids.add(reservation.event.txnId))
                    assertTrue(collector.acknowledge(reservation.event.txnId, reservation.token))
                }
                assertEquals(200, ids.size)
                assertNull(collector.claim("C1"))
            }
        }
    }

    @Test
    fun `two consumers racing for one event receive exactly one reservation`() {
        EventCollector(clock = clock).use { collector ->
            collector.publish(Event("E1", "hello"))
            withPool(2) { pool ->
                val start = CyclicBarrier(3)
                val attempts = (1..2).map { consumer ->
                    pool.submit<Reservation?> {
                        start.await(5, SECONDS)
                        collector.claim("C$consumer")
                    }
                }
                start.await(5, SECONDS)
                val reservations = attempts.map { it.get(5, SECONDS) }.filterNotNull()
                assertEquals(1, reservations.size)
                assertEquals("E1", reservations.single().event.txnId)
            }
        }
    }

    @Test
    fun `multiple consumers claim and complete every event once while leases remain valid`() {
        EventCollector(clock = clock).use { collector ->
            repeat(200) { collector.publish(Event("E$it", "payload")) }
            withPool(4) { pool ->
                val start = CyclicBarrier(5)
                val seen = ConcurrentHashMap.newKeySet<String>()
                val consumers = (1..4).map { consumer ->
                    pool.submit {
                        start.await(5, SECONDS)
                        repeat(50) {
                            val reservation = checkNotNull(collector.claim("C$consumer"))
                            assertTrue(seen.add(reservation.event.txnId))
                            assertTrue(collector.acknowledge(reservation.event.txnId, reservation.token))
                        }
                    }
                }
                start.await(5, SECONDS)
                consumers.forEach { it.get(5, SECONDS) }
                assertEquals(200, seen.size)
                assertNull(collector.claim("C5"))
            }
        }
    }

    @Test
    fun `business logic for different events runs concurrently outside the lock`() {
        EventCollector(clock = clock).use { collector ->
            repeat(2) { collector.publish(Event("E$it", "payload")) }
            withPool(2) { pool ->
                val processing = CyclicBarrier(2)
                val consumers = (1..2).map { consumer ->
                    pool.submit {
                        val reservation = checkNotNull(collector.claim("C$consumer"))
                        processing.await(5, SECONDS)
                        assertTrue(collector.acknowledge(reservation.event.txnId, reservation.token))
                    }
                }
                consumers.forEach { it.get(5, SECONDS) }
            }
        }
    }

    @Test
    fun `concurrent publishers cannot exceed capacity`() {
        EventCollector(capacity = 10, clock = clock).use { collector ->
            withPool(2) { pool ->
                val start = CyclicBarrier(3)
                val accepted = AtomicInteger()
                val rejected = AtomicInteger()
                val producers = (1..2).map { producer ->
                    pool.submit {
                        start.await(5, SECONDS)
                        repeat(20) {
                            try {
                                collector.publish(Event("P$producer-$it", "payload"))
                                accepted.incrementAndGet()
                            } catch (_: RejectedExecutionException) {
                                rejected.incrementAndGet()
                            }
                        }
                    }
                }
                start.await(5, SECONDS)
                producers.forEach { it.get(5, SECONDS) }
                assertEquals(10, accepted.get())
                assertEquals(30, rejected.get())
                repeat(10) { assertNotNull(collector.claim("C1")) }
                assertNull(collector.claim("C1"))
            }
        }
    }

    @Test
    fun `late acknowledgment racing recovery cannot remove a replacement reservation`() {
        EventCollector(clock = clock).use { collector ->
            collector.publish(Event("E1", "hello"))
            val old = checkNotNull(collector.claim("C1"))
            clock.advance(Duration.ofSeconds(30))
            withPool(2) { pool ->
                val start = CyclicBarrier(3)
                val lateAck = pool.submit<Boolean> {
                    start.await(5, SECONDS)
                    collector.acknowledge("E1", old.token)
                }
                val replacement = pool.submit<Reservation> {
                    start.await(5, SECONDS)
                    collector.recoverExpiredLeases()
                    checkNotNull(collector.claim("C2"))
                }
                start.await(5, SECONDS)
                assertFalse(lateAck.get(5, SECONDS))
                assertTrue(collector.acknowledge("E1", replacement.get(5, SECONDS).token))
            }
        }
    }

    @Test
    fun `waiting consumer receives a newly published event`() {
        EventCollector(clock = clock).use { collector ->
            withPool(1) { pool ->
                val started = CountDownLatch(1)
                val waiting = pool.submit<Reservation?> {
                    started.countDown()
                    collector.claim("C1", Duration.ofSeconds(2))
                }
                assertTrue(started.await(5, SECONDS))
                collector.publish(Event("E1", "hello"))
                assertEquals("E1", checkNotNull(waiting.get(5, SECONDS)).event.txnId)
            }
        }
    }

    @Test
    fun `empty claim waits for its bounded timeout even with a frozen clock`() {
        EventCollector(clock = clock).use { collector ->
            val start = System.nanoTime()
            assertNull(collector.claim("C1", Duration.ofMillis(20)))
            assertTrue(System.nanoTime() - start >= Duration.ofMillis(20).toNanos())
        }
    }

    @Test
    fun `waiting claim can be interrupted`() {
        EventCollector(clock = clock).use { collector ->
            withPool(1) { pool ->
                val started = CountDownLatch(1)
                val waiting = pool.submit<Boolean> {
                    started.countDown()
                    try {
                        collector.claim("C1", Duration.ofSeconds(30))
                        false
                    } catch (_: InterruptedException) {
                        true
                    }
                }
                assertTrue(started.await(5, SECONDS))
                pool.shutdownNow()
                assertTrue(waiting.get(5, SECONDS))
            }
        }
    }

    @Test
    fun `closing collector wakes consumers and stops accepting publications`() {
        val collector = EventCollector(clock = clock)
        collector.use {
            withPool(1) { pool ->
                val started = CountDownLatch(1)
                val waiting = pool.submit<Reservation?> {
                    started.countDown()
                    collector.claim("C1", Duration.ofSeconds(30))
                }
                assertTrue(started.await(5, SECONDS))
                collector.close()
                assertNull(waiting.get(5, SECONDS))
                assertThrows(IllegalStateException::class.java) {
                    collector.publish(Event("E1", "closed"))
                }
                assertFalse(collector.acknowledge("E1", "anything"))
            }
        }
    }
}

internal fun withPool(threads: Int, block: (ExecutorService) -> Unit) {
    val pool = Executors.newFixedThreadPool(threads)
    try {
        block(pool)
    } finally {
        pool.shutdownNow()
        assertTrue(pool.awaitTermination(5, SECONDS), "Executor did not terminate")
    }
}
