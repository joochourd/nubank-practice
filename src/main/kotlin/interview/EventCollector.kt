package interview

import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ConcurrentHashMap

class EventCollector(capacity: Int = 1_000) {
    data class Reservation(val event: Event, val reservedAt: Instant, val token: UUID)

    private val lock = Any()
    private val events = ArrayBlockingQueue<Event>(capacity)
    private val processedTransactions = ConcurrentHashMap<String, Instant>()
    private val inFlight = ConcurrentHashMap<String, Reservation>()

    fun publish(event: Event) {
        val oldestAllowedTimestamp = Instant.now().minus(Duration.ofMinutes(10))
        if (event.timestamp.isBefore(oldestAllowedTimestamp)) {
            return
        }

        synchronized(lock) {
            if (processedTransactions.containsKey(event.txnId)) {
                return
            }

            events.add(event)
        }
    }

    fun take(): Event {
        return events.take()
    }

    fun reserve(event: Event): Reservation? {
        synchronized(lock) {
            val id = event.txnId

            if (processedTransactions.containsKey(id) || inFlight.containsKey(id)) {
                return null
            }

            val reservation = Reservation(event, Instant.now(), UUID.randomUUID())
            inFlight[id] = reservation
            return reservation
        }
    }

    fun markProcessed(txnId: String, token: UUID, now: Instant = Instant.now()): Boolean {
        synchronized(lock) {
            val reservation = inFlight[txnId] ?: return false
            if (reservation.token != token) {
                return false
            }
            if (!now.isBefore(reservation.reservedAt.plusSeconds(30))) {
                return false
            }

            processedTransactions[txnId] = now
            inFlight.remove(txnId)
            return true
        }
    }

    fun recoverExpiredReservations(now: Instant = Instant.now()) {
        synchronized(lock) {
            for ((id, reservation) in inFlight) {
                if (now.isBefore(reservation.reservedAt.plusSeconds(30))) {
                    continue
                }

                val event = reservation.event
                val oldestAllowedTimestamp = now.minus(Duration.ofMinutes(10))
                if (event.timestamp.isBefore(oldestAllowedTimestamp)) {
                    inFlight.remove(id)
                } else if (events.offer(event)) {
                    inFlight.remove(id)
                }
            }
        }
    }
}
