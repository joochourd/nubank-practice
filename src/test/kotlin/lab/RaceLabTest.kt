package lab

import interview.Event
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

/**
 * Experimento aislado con un error intencional. El test verifica que se puede
 * reproducir la carrera. No es el contrato del collector que vas a diseñar.
 */
class RaceLabTest {
    @Test
    fun `two consumers see the same pending event`() {
        val pending = ConcurrentLinkedQueue<Event>()
        pending.add(Event("E1", "hello"))
        val deliveries = ConcurrentLinkedQueue<String>()
        val bothHaveRead = CyclicBarrier(2)
        val pool = Executors.newFixedThreadPool(2)

        try {
            val attempts = listOf("C1", "C2").map { consumer ->
                pool.submit<String> {
                    val event = checkNotNull(pending.peek())
                    // Pause here until the other consumer has also read the event.
                    bothHaveRead.await(5, SECONDS)

                    val removed = pending.remove(event)
                    deliveries.add(event.txnId)
                    "$consumer | read=${event.txnId} | removed=$removed | processed=${event.txnId}"
                }
            }

            attempts.forEach { println(it.get(10, SECONDS)) }
            println("Deliveries: $deliveries")
            // Characterize the intentional bug, not the desired behavior.
            assertEquals(listOf("E1", "E1"), deliveries.toList())
        } finally {
            pool.shutdownNow()
        }
    }
}
