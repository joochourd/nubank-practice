package interview

import java.time.Instant

data class Event(
    val txnId: String,
    val payload: String,
    val timestamp: Instant,
)
