package interview

import java.time.Instant
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

fun main() {
    val collector = EventCollector()
    val consumers = Executors.newFixedThreadPool(2)

    try {
        for (consumerId in 1..2) {
            consumers.execute {
                val event = collector.take()
                val reservation = collector.reserve(event)
                if (reservation != null) {
                    println("Consumer $consumerId processing ${event.txnId}")

                    Thread.sleep(1_000) // Simulates processing outside the lock.

                    val accepted = collector.markProcessed(event.txnId, reservation.token)
                    if (accepted) {
                        println("Consumer $consumerId finished ${event.txnId}")
                    } else {
                        println("Consumer $consumerId completion rejected for ${event.txnId}")
                    }
                } else {
                    println("Consumer $consumerId discarded duplicate ${event.txnId}")
                }
            }
        }

        collector.publish(Event("E1", "first event", Instant.now()))
        collector.publish(Event("E2", "second event", Instant.now()))
    } finally {
        consumers.shutdown()
        if (!consumers.awaitTermination(5, TimeUnit.SECONDS)) {
            consumers.shutdownNow()
        }
    }
}
