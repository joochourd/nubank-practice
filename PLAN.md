# Práctica por partes

## Paso actual: cola bloqueante y reservas

- `Event` contiene transaction ID, payload y timestamp de creación.
- `EventCollector` usa `ArrayBlockingQueue`, con sincronización interna de Java.
- `publish(event)` descarta el evento si su timestamp tiene más de diez minutos. Si está vigente, lo agrega; si la cola está llena, lanza `IllegalStateException`.
- `take()` retira un evento y espera si la cola está vacía.
- Antes de procesar, el consumidor llama a `reserve(event)`. Comprueba los mapas de procesados y en curso y registra el evento en `inFlight`, todo bajo un único lock.
- `reserve` devuelve una reserva con un token UUID único, o `null` si no puede reservar. El consumidor descarta ese duplicado. La espera en `take` y el procesamiento quedan fuera del lock.
- Un `ConcurrentHashMap` compartido guarda IDs y timestamps de finalización. El consumidor llama a `markProcessed` al terminar; `publish` descarta los IDs presentes en ese mapa.
- Los registros de transacciones procesadas no vencen: duran toda la ejecución en memoria.
- Al finalizar, `markProcessed(txnId, token)` exige el token de la reserva actual y que no hayan vencido sus treinta segundos. Si acepta, registra el ID como procesado y lo elimina de `inFlight` bajo el mismo lock. Devuelve un booleano; rechaza confirmaciones viejas o repetidas. Las consultas del mapa en `publish` también usan ese lock.
- Cada reserva guarda el evento y la hora de reserva. `recoverExpiredReservations()` devuelve a la cola las reservas que cumplen treinta segundos; descarta sus eventos si ya tienen más de diez minutos. Conserva el timestamp original.
- Si la cola está llena, conserva la reserva para intentar recuperarla en la próxima llamada. El método todavía debe invocarse explícitamente; no hay scheduler.
- El main ejecuta dos tareas consumidoras en un executor de dos hilos. Cada una retira y procesa un evento.
- El hilo principal publica E1 y E2. Una pausa de un segundo simula el procesamiento fuera de la cola.

Por pedido de Joaquín, dejamos los tests para más adelante.
La antigüedad se revisa al publicar y al recuperar. La revisión al retirar, la ejecución periódica de la recuperación y los productores independientes quedan pendientes. También queda pendiente cerrar el hueco entre `take` y `reserve`: si el consumidor falla entre esas llamadas, el evento ya salió de la cola y aún no está en `inFlight`. El plazo de treinta segundos permite reintentar, pero no demuestra que el consumidor haya muerto. El token protege el estado del collector; no impide efectos duplicados de un consumidor lento.
Las siguientes decisiones se discuten de a una antes de implementarlas.

La implementación anterior y sus tests están en `archive/previous-solution`, fuera del código que compila Gradle.
