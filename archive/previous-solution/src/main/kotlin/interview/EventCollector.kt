package interview

import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.ArrayDeque
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit.NANOSECONDS
import java.util.concurrent.TimeUnit.SECONDS

data class Reservation(
    val event: Event,
    val consumerId: String,
    val token: String,
    val publishedAt: Instant,
    val leaseExpiresAt: Instant,
)

/** In-memory leases only: transaction IDs must be unique for newly published events. */
class EventCollector(
    private val capacity: Int = 1_000,
    private val clock: Clock = Clock.systemUTC(),
    private val eventValidity: Duration = Duration.ofMinutes(10),
    private val leaseDuration: Duration = Duration.ofSeconds(30),
    private val recoveryInterval: Duration = Duration.ofSeconds(1),
) : AutoCloseable {
    private data class PublishedEvent(val event: Event, val publishedAt: Instant)

    private val lock = Object()
    private val pending = ArrayDeque<PublishedEvent>()
    private val inFlight: MutableMap<String, Reservation> = mutableMapOf()
    private var closed = false
    private val recoveryExecutor: ScheduledExecutorService

    init {
        require(capacity > 0) { "capacity must be positive" }
        require(!eventValidity.isNegative && !eventValidity.isZero) { "eventValidity must be positive" }
        require(!leaseDuration.isNegative && !leaseDuration.isZero) { "leaseDuration must be positive" }
        require(!recoveryInterval.isNegative && !recoveryInterval.isZero) { "recoveryInterval must be positive" }
        val intervalNanos = recoveryInterval.toNanos()
        recoveryExecutor = Executors.newSingleThreadScheduledExecutor { task ->
            Thread(task, "event-collector-recovery")
        }
        recoveryExecutor.scheduleWithFixedDelay(::recoverExpiredLeases, intervalNanos, intervalNanos, NANOSECONDS)
    }

    /** Rejects immediately if pending + in-flight events have reached capacity. */
    fun publish(event: Event): Unit = synchronized(lock) {
        check(!closed) { "Collector is closed" }
        val now = clock.instant()
        recoverLocked(now)
        if (pending.size + inFlight.size >= capacity) {
            throw RejectedExecutionException("Collector capacity $capacity exhausted")
        }
        pending.addLast(PublishedEvent(event, now))
        lock.notifyAll()
    }

    /** Returns null on timeout/close. Waiting releases the monitor; business logic runs in the caller. */
    @Throws(InterruptedException::class)
    fun claim(consumerId: String, waitTimeout: Duration = Duration.ZERO): Reservation? {
        require(!waitTimeout.isNegative) { "waitTimeout must not be negative" }
        val timeoutNanos = waitTimeout.toNanos()
        val started = System.nanoTime()
        synchronized(lock) {
            while (!closed) {
                val now = clock.instant()
                recoverLocked(now)
                val published = pending.pollFirst()
                if (published != null) {
                    val reservation = Reservation(
                        published.event, consumerId, UUID.randomUUID().toString(),
                        published.publishedAt, now.plus(leaseDuration),
                    )
                    inFlight[published.event.txnId] = reservation
                    return reservation
                }
                // Elapsed waiting time must advance even when an injected Clock is frozen.
                val remaining = timeoutNanos - (System.nanoTime() - started)
                if (remaining <= 0) return null
                NANOSECONDS.timedWait(lock, remaining)
            }
            return null
        }
    }

    fun acknowledge(eventId: String, token: String): Boolean = synchronized(lock) {
        if (closed) return@synchronized false
        recoverLocked(clock.instant())
        if (inFlight[eventId]?.token != token) return@synchronized false
        inFlight.remove(eventId)
        true
    }

    fun recoverExpiredLeases() = synchronized(lock) {
        if (!closed) recoverLocked(clock.instant())
    }

    private fun recoverLocked(now: Instant) {
        pending.removeIf { !now.isBefore(it.publishedAt.plus(eventValidity)) }
        var recovered = false
        val iterator = inFlight.values.iterator()
        while (iterator.hasNext()) {
            val reservation = iterator.next()
            if (!now.isBefore(reservation.publishedAt.plus(eventValidity))) {
                iterator.remove()
            } else if (!now.isBefore(reservation.leaseExpiresAt)) {
                iterator.remove()
                pending.addLast(PublishedEvent(reservation.event, reservation.publishedAt))
                recovered = true
            }
        }
        if (recovered) lock.notifyAll()
    }

    /** Stops maintenance, discards in-memory work and wakes waiting consumers. */
    override fun close() {
        synchronized(lock) {
            closed = true
            pending.clear()
            inFlight.clear()
            lock.notifyAll()
        }
        recoveryExecutor.shutdownNow()
        // Never wait for an executor while holding the collector lock.
        try {
            check(recoveryExecutor.awaitTermination(5, SECONDS)) { "Recovery executor did not terminate" }
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
        }
    }
}
