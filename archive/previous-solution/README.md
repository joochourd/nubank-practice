# Event collector · Kotlin/JVM

Simulacro de 60 minutos con un proyecto ya configurado. Podés hacerlo por etapas, sin reloj, si querés discutir cada decisión. El ejercicio se reconstruyó a partir de un relato. No es material oficial de Nubank.

## Empezar en Codex

1. Descomprimí el ZIP y abrí la carpeta `event-collector` como proyecto en Codex. En la raíz vas a ver `gradlew`, `build.gradle.kts` y `AGENTS.md`.
2. Abrí [CHALLENGE.md](CHALLENGE.md) y [PLAN.md](PLAN.md) en paralelo. El primero contiene el enunciado en inglés. En el segundo anotá las respuestas del entrevistador y el orden de trabajo.
3. Usá este mensaje para empezar con concurrencia.

> Leé AGENTS.md y CHALLENGE.md. Empecemos con el caso de un evento y dos consumidores. Haceme una sola pregunta y esperá mi hipótesis. Por ahora no edites nada ni ejecutes el laboratorio.

Para practicar la entrevista completa desde cero, usá este otro mensaje.

> Let's do a mock interview in English. Start with CHALLENGE.md. Let me clarify the requirements and propose a plan. Only switch to coding partner when I explicitly ask you to work on an implementation step.

## Ejecutar

Usá un JDK 21 y conexión a internet para la primera descarga. El wrapper incluido obtiene Gradle 8.14.3. El proyecto usa Kotlin 2.2.21 y JUnit 5.12.2. Podés trabajar en un proceso sin configurar servicios externos.

| Objetivo | Windows PowerShell | macOS o Linux |
| --- | --- | --- |
| Compilar | `.\gradlew.bat classes` | `./gradlew classes` |
| Ejecutar todos los tests | `.\gradlew.bat test` | `./gradlew test` |
| Ejecutar la demo | `.\gradlew.bat run` | `./gradlew run` |
| Repetir el experimento | `.\gradlew.bat test --tests lab.RaceLabTest --rerun` | `./gradlew test --tests lab.RaceLabTest --rerun` |

Si al descomprimir en macOS o Linux se pierde el permiso de ejecución, usá `chmod +x gradlew` una vez.

## Primera discusión

Un evento vigente E1 espera en el collector. C1 y C2 intentan tomarlo al mismo tiempo. Antes de ejecutar el experimento, escribí una secuencia de operaciones para los dos consumidores y tu predicción del resultado.

En [RaceLabTest.kt](src/test/kotlin/lab/RaceLabTest.kt) hay una carrera intencional. El experimento coordina dos hilos y muestra lo que observó cada uno. **Que este test pase significa que se reprodujo el problema.** Mantenelo como referencia mientras desarrollás tu propia solución.

## Trabajo de entrevista

El único código de aplicación que recibís es [Event.kt](src/main/kotlin/interview/Event.kt). El campo `payload` es un String por simplicidad. El diseño de la API del collector y el origen del tiempo quedan abiertos.

Escribí los tests de tu solución en `src/test/kotlin/interview/` y la implementación en `src/main/kotlin/interview/`. Acordá el primer caso, escribí una prueba que falle y hacela pasar. Sumá una prueba de integración que recorra el flujo acordado. Antes de cerrar, revisá posibles carreras, errores, uso de memoria y qué medirías en producción.

## Solución implementada

El proyecto contiene tres archivos de producción: `Event.kt`, `EventCollector.kt` y `Main.kt`.
No agrega dependencias de ejecución, coroutines ni infraestructura externa. El build genera bytecode para Java 17.

`publish(event)` guarda el evento con la hora del `Clock` al aceptarlo. Los IDs de transacción de nuevas publicaciones deben ser únicos: no hay una ventana de deduplicación. La validez predeterminada es de diez minutos desde esa publicación y no se renueva al reintentar. Si `pending + inFlight` alcanza la capacidad, lanza `RejectedExecutionException`; publicar sobre un collector cerrado lanza `IllegalStateException`.

`claim(consumerId)` devuelve una `Reservation` o `null` si no hay trabajo. También acepta un `waitTimeout`: el consumidor espera sin ocupar el monitor y puede ser interrumpido. La reserva incluye el evento, consumidor, hora original, vencimiento de lease y un token UUID nuevo. El lease predeterminado dura treinta segundos. El consumidor procesa fuera del collector y llama `acknowledge(eventId, token)`, que devuelve `true` únicamente si coinciden el token actual, la validez del evento y un lease todavía vigente. Al cumplirse exactamente un plazo, se considera vencido.

Un `ScheduledExecutorService` ejecuta `recoverExpiredLeases()` periódicamente: elimina eventos vencidos en ambas estructuras y mueve las reservas vencidas todavía válidas al final de la cola. También se hace mantenimiento al publicar, reclamar y confirmar para que la corrección no dependa de la puntualidad del scheduler. La recuperación conserva la publicación original y no consume un lugar adicional. El intervalo, la capacidad y ambos plazos son configurables.

Todas las lecturas y modificaciones del estado compartido usan un único monitor privado mediante `synchronized`. Son atómicas la comprobación de capacidad y publicación, la transferencia de pendiente a reservado, la validación y eliminación por token, y cada recuperación. Así se evitan reservas simultáneas del mismo evento, pérdidas al moverlo entre estructuras, superar la capacidad y que una confirmación vieja borre una reserva nueva.

`wait`/`notifyAll` permiten esperar publicaciones y recuperaciones sin busy waiting. La condición se revisa en un bucle para tolerar despertares espurios y consumidores que compiten por el mismo trabajo. El tiempo de espera se mide con `System.nanoTime()` para funcionar incluso si el `Clock` de los tests está detenido; el `Clock` determina la validez y los leases. `ExecutorService` ejecuta tareas concurrentes; el scheduler mantiene las reservas aunque un consumidor termine. `close()` detiene el scheduler, descarta el trabajo en memoria y despierta a los consumidores; el dueño debe cerrar también sus executors. No se espera la terminación de un executor sosteniendo el lock.

La demo usa dos productores y tres consumidores, validez de tres segundos y leases de 750 ms. Un consumidor abandona su reserva, otro la recupera, se rechaza el token viejo y finalmente se deja vencer un evento pendiente. Las esperas reales breves de la demo sirven para mostrar el paso del tiempo; los tests de expiración avanzan un reloj controlable sin `Thread.sleep`.

Los tests de aceptación cubren publicación, confirmación, capacidad, límites temporales, reintentos, tokens viejos y cierre. Los tests concurrentes usan barreras y latches con esperas acotadas. La integración verifica que el scheduler recupere una reserva y despierte a otro consumidor antes del timeout de su espera. El laboratorio original permanece separado: que pase significa que reprodujo su carrera deliberada.

## Garantías y límites

La entrega admite reintentos y procesamiento duplicado; no garantiza exactly-once. Si el consumidor realiza un efecto y falla antes del ack, otro puede repetirlo. Un consumidor lento puede seguir trabajando después de perder su lease y coincidir con el reemplazo: el token protege el estado del collector, pero no deshace ni impide efectos externos. La validez limita los reintentos, por lo que tampoco se garantiza procesar todo evento antes de vencer.

El sistema vive en una sola JVM y pierde todo al reiniciarla. El cierre es inmediato, no un drenaje del trabajo pendiente. No hay renovación de leases, equidad entre consumidores ni orden global de procesamiento. La capacidad limita la cantidad de eventos, no los bytes de sus payloads. El mantenimiento recorre las estructuras bajo el monitor: es O(capacidad), una elección sencilla apropiada para este ejercicio. Los plazos usan el reloj de pared inyectado; saltos del reloj pueden adelantar o demorar vencimientos.

En un sistema distribuido harían falta almacenamiento durable compartido y operaciones condicionales o transacciones para reservar, confirmar y recuperar de forma atómica entre procesos. Un lock local no coordina varias JVM. También harían falta una política común del tiempo y vencimiento, idempotencia o fencing en los destinos de los efectos, backpressure, observabilidad y, según la carga, renovación de leases y límites de reintentos con una cola de fallos. Una cola compartida por sí sola no garantiza exactly-once.
