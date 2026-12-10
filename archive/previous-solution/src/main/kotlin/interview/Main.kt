package interview

import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.MILLISECONDS
import java.util.concurrent.TimeUnit.SECONDS

fun main() {
    val validity = Duration.ofSeconds(3)
    EventCollector(
        capacity = 10,
        eventValidity = validity,
        leaseDuration = Duration.ofMillis(750),
        recoveryInterval = Duration.ofMillis(50),
    ).use { collector ->
        val producers = Executors.newFixedThreadPool(2)
        val consumers = Executors.newFixedThreadPool(3)
        try {
            println("Demo: validity=3s, lease=750ms, recovery every 50ms")
            val start = CountDownLatch(1)
            val publications = (1..2).map { producer ->
                producers.submit {
                    check(start.await(5, SECONDS))
                    repeat(3) { index ->
                        val event = Event("P$producer-E$index", "payload from producer $producer")
                        collector.publish(event)
                        println("PUBLISH ${event.txnId}")
                        MILLISECONDS.sleep(100) // Producers keep generating while consumers process.
                    }
                }
            }
            start.countDown()

            // This task exits without acknowledging, simulating a consumer failure.
            val abandoned = consumers.submit<Reservation> {
                val reservation = checkNotNull(collector.claim("failed-consumer", Duration.ofSeconds(2)))
                println("FAIL    ${reservation.event.txnId}: consumer exits without acknowledgment")
                reservation
            }.get(5, SECONDS)
            val completed = CountDownLatch(6)
            val workers = (1..3).map { id ->
                consumers.submit {
                    try {
                        while (!Thread.currentThread().isInterrupted) {
                            val reservation = collector.claim("C$id", Duration.ofSeconds(1)) ?: continue
                            val recovered = reservation.event.txnId == abandoned.event.txnId
                            println("${if (recovered) "RETRY  " else "PROCESS"} ${reservation.event.txnId} by C$id")
                            // Simulated business work, outside the collector's lock.
                            MILLISECONDS.sleep(50)
                            check(collector.acknowledge(reservation.event.txnId, reservation.token))
                            println("ACK     ${reservation.event.txnId} by C$id")
                            completed.countDown()
                        }
                    } catch (_: InterruptedException) {
                        Thread.currentThread().interrupt()
                    }
                }
            }
            publications.forEach { it.get(5, SECONDS) }
            check(completed.await(10, SECONDS)) { "Processing did not complete in time" }
            println("STALE   old token accepted=${collector.acknowledge(abandoned.event.txnId, abandoned.token)}")
            workers.forEach { it.cancel(true) }
        } finally {
            try {
                stop(producers)
            } finally {
                stop(consumers)
            }
        }

        // No consumers remain, so this event stays pending until its validity expires.
        collector.publish(Event("expires", "will never be processed"))
        println("PUBLISH expires: leaving it pending for ${validity.seconds}s")
        MILLISECONDS.sleep(validity.toMillis() + 100)
        check(collector.claim("observer") == null)
        println("EXPIRED expires: discarded; no event available")
    }
    println("Done: all executors stopped")
}

private fun stop(executor: ExecutorService) {
    executor.shutdownNow()
    try {
        check(executor.awaitTermination(5, SECONDS)) { "Executor did not terminate" }
    } catch (_: InterruptedException) {
        Thread.currentThread().interrupt()
    }
}
