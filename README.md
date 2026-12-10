# Event collector · Práctica de AI Coding

Ejercicio de preparación para una entrevista de AI Coding de Nubank, implementado paso a paso en Kotlin/JVM. Es una reconstrucción para practicar, no material oficial de Nubank.

Este repositorio conserva el punto en el que decidimos detener la práctica. Hay una implementación pequeña para estudiar y explicar, con limitaciones conocidas. No representa una solución completa del enunciado.

## Ejecutar

Recomendado: JDK 21. El proyecto genera bytecode para Java 17, usa Kotlin 2.2.21 y trae el wrapper de Gradle 8.14.3. La primera ejecución necesita internet para descargar Gradle y las dependencias.

```bash
./gradlew classes
./gradlew run
```

En Windows, usar `gradlew.bat classes` y `gradlew.bat run`. En macOS/Linux, si el wrapper no tiene permiso de ejecución: `chmod +x gradlew`.

La demo crea dos tareas consumidoras en un executor de dos hilos. Cada tarea toma y procesa un único evento. El hilo principal publica E1 y E2; todavía no hay dos productores independientes ni consumidores en un bucle continuo.

Una salida posible es:

```text
Consumer 1 processing E1
Consumer 2 processing E2
Consumer 1 finished E1
Consumer 2 finished E2
```

El orden y la asignación de eventos pueden variar. El segundo consumidor puede procesar mientras el primero sigue trabajando. La pausa de un segundo solamente simula trabajo; se ejecuta fuera del lock. El main solicita el cierre del executor y espera hasta cinco segundos antes de interrumpir las tareas restantes.

## Requerimientos que discutimos

Había dos variantes del ejercicio:

| Variante | Regla temporal | Otros requisitos |
| --- | --- | --- |
| Enunciado reconstruido en [CHALLENGE.md](CHALLENGE.md) | Descartar eventos con más de diez minutos de antigüedad | Dos productores, múltiples consumidores y reintento si un consumidor falla |
| Variante del audio discutida durante la práctica | Descartar un ID si fue procesado en los últimos diez minutos | No especificaba por sí sola la recuperación ante fallos |

Para esta implementación acordamos combinar antigüedad y deduplicación, con una decisión adicional: **los IDs procesados se recuerdan durante toda la ejecución**, sin vencer a los diez minutos.

Por lo tanto, hay tres reglas diferentes:

- **Antigüedad:** el timestamp del evento determina si tiene más de diez minutos.
- **Deduplicación:** un ID cuyo procesamiento terminó queda registrado permanentemente en memoria.
- **Reserva:** un intento de procesamiento tiene treinta segundos de vigencia antes de poder recuperarse.

No existe una ventana temporal de deduplicación. Tampoco se garantiza que el trabajo sobreviva a un reinicio de la JVM.

## Estructura

```text
src/main/kotlin/interview/
  Event.kt             ID, payload y timestamp del evento
  EventCollector.kt    Cola, registros de procesados, reservas y recuperación manual
  Main.kt              Dos consumidores y publicación de dos eventos
src/test/kotlin/lab/    Laboratorio original con una carrera intencional
archive/               Implementación anterior, fuera del código activo
PLAN.md                Decisiones y asuntos pendientes de la práctica
```

Usamos una sola JVM, memoria local y utilidades estándar de Java. No hay coroutines, bases de datos, servicios externos, frameworks de inyección de dependencias ni capas adicionales.

## Decisiones paso a paso

### 1. Empezar solamente por una cola bloqueante

Elegimos `ArrayBlockingQueue<Event>` para separar publicación y consumo sin escribir nuestra propia sincronización de la cola.

- `publish` usa `add`: si la cola está llena, lanza `IllegalStateException`.
- `take` retira y devuelve un evento atómicamente. Si no hay eventos, espera sin busy waiting y puede ser interrumpido.
- La capacidad predeterminada es 1.000 y puede configurarse en el constructor.

La capacidad limita los eventos pendientes de la cola, no la suma de pendientes y reservas ni los bytes ocupados por sus payloads.

Retirar de la cola no significa terminar de procesar. Si un consumidor retira un evento, los demás ya no pueden retirar esa misma entrada; pueden tomar otras y procesarlas en paralelo.

### 2. Descartar eventos viejos

Agregamos `timestamp: Instant` a `Event`. Es obligatorio: quien construye el evento proporciona su hora de creación. La demo utiliza `Instant.now()`.

`publish` compara ese timestamp con el instante actual menos diez minutos y descarta los eventos anteriores a ese límite. El criterio es estrictamente más de diez minutos; la hora original no se modifica al recuperar un evento.

Por ahora la validación se hace al publicar y al recuperar. Un evento puede envejecer mientras espera en la cola: la revisión al retirarlo o reservarlo quedó pendiente.

### 3. Recordar transacciones procesadas

Agregamos un `ConcurrentHashMap<String, Instant>` llamado `processedTransactions`:

```text
txnId → instante en que terminó su procesamiento
```

El consumidor registra el ID al terminar correctamente. `publish` descarta un evento si su ID ya está en ese mapa. La hora de finalización queda guardada, pero no se usa para vencer el registro.

Ese timestamp es distinto del timestamp de creación del evento. El mapa crece con los IDs procesados durante la ejecución; elegimos conservarlos permanentemente en memoria.

### 4. Evitar que dos consumidores procesen el mismo ID simultáneamente

Registrar solamente al finalizar deja una carrera: dos copias del mismo ID pueden entrar en la cola antes de que alguna termine de procesarse.

Agregamos `inFlight`, un segundo mapa que conserva las reservas en curso, incluido el evento completo. Antes de procesar, cada consumidor llama a `reserve(event)`.

La reserva comprueba que el ID no esté ni en procesados ni en curso y después lo registra. Esas operaciones se ejecutan juntas bajo un único lock privado mediante `synchronized`.

Los mapas concurrentes hacen seguras sus operaciones individuales. El lock hace atómica la secuencia que involucra ambos mapas. Con el acceso actual, ese lock también permitiría proteger mapas comunes; conservamos los concurrentes elegidos durante la práctica.

Al finalizar, el registro en procesados y la eliminación de la reserva también ocurren bajo ese mismo lock. Así otro consumidor no puede observar un estado intermedio en el que el ID haya desaparecido de ambos registros.

El procesamiento y la espera bloqueante de `take` quedan fuera del lock. Diferentes eventos pueden procesarse en paralelo.

### 5. Recuperar una reserva después de treinta segundos

Cada reserva guarda el evento y el instante en que fue creada. `recoverExpiredReservations()` recorre las reservas bajo el lock:

1. Deja intactas las que todavía no cumplieron treinta segundos.
2. Descarta las vencidas cuyo evento ya tiene más de diez minutos.
3. Devuelve a la cola los demás eventos vencidos, conservando su timestamp original, y elimina su reserva.

Usamos `offer` al recuperar para no bloquear con la cola llena mientras sostenemos el lock. Si no hay espacio, el evento permanece en `inFlight` para intentarlo en otra llamada. No se pierde por falta de capacidad durante esa recuperación.

La recuperación se invoca explícitamente:

```kotlin
collector.recoverExpiredReservations()
```

La ejecución periódica se dejó para otra etapa. El parámetro opcional `now` permite recorrer el comportamiento con un instante posterior sin esperar treinta segundos reales.

El vencimiento no demuestra que el consumidor murió: también puede estar lento. No interrumpimos ni detenemos automáticamente al consumidor original.

### 6. Distinguir intentos con un token de reserva

Un ID identifica la transacción; un UUID identifica un intento particular de procesamiento. `reserve` devuelve una `Reservation` con el evento, la hora de reserva y ese token, o `null` si el ID ya está registrado o reservado.

```text
C1 reserva E1 con token A.
La reserva vence y recuperamos E1.
C2 reserva E1 con token B.
C1 confirma con A: se rechaza.
C2 confirma con B, todavía vigente: se acepta.
```

`markProcessed(txnId, token)` comprueba bajo el mismo lock que exista la reserva, que coincida el token actual y que todavía no hayan transcurrido sus treinta segundos. Al cumplirse exactamente ese plazo, la confirmación se rechaza, aunque todavía no se haya ejecutado la recuperación.

Si acepta, registra el ID en procesados, elimina la reserva y devuelve `true`. Una confirmación incorrecta, vieja, vencida o repetida devuelve `false`. Su parámetro opcional `now` permite comprobar el límite temporal manualmente.

## API actual

| Operación | Resultado |
| --- | --- |
| `publish(event)` | Descarta eventos viejos o IDs procesados; encola los demás. Rechaza por excepción si la cola está llena. |
| `take()` | Espera y retira una entrada de la cola. |
| `reserve(event)` | Reserva el ID y devuelve evento, hora y token; devuelve `null` si no puede reservar. |
| `markProcessed(txnId, token)` | Confirma solamente la reserva actual vigente y devuelve si fue aceptada. |
| `recoverExpiredReservations()` | Recupera manualmente las reservas vencidas que puedan volver a encolarse y elimina los eventos vencidos. |

Un duplicado puede entrar en la cola mientras el original está pendiente o procesándose. La comprobación en `reserve` evita que ambos consigan una reserva simultáneamente o que se vuelva a procesar un ID ya completado.

## Qué queda pendiente

Decidimos detenernos en esta versión para poder revisarla y explicar cada decisión. Los siguientes puntos siguen abiertos:

- **Caída entre `take` y `reserve`:** son dos operaciones separadas. El consumidor puede retirar un evento y fallar antes de registrarlo en `inFlight`; ese evento no queda disponible para la recuperación actual.
- **Eventos que envejecen en la cola:** falta validar su antigüedad antes de empezar a procesarlos. `markProcessed` verifica el lease, pero no la antigüedad del evento.
- **Ejecución periódica:** la recuperación no se dispara sola.
- **Demo completa:** faltan dos productores independientes, consumidores que sigan tomando trabajo y una demostración de fallo y recuperación integrada al main.
- **Tiempo y configuración:** los diez minutos y los treinta segundos están fijos. Se usa `Instant.now()`; todavía no se inyecta `Clock`.
- **Tests de la nueva versión:** se postergaron explícitamente durante la reescritura.

Los tokens protegen el estado del collector frente a confirmaciones viejas. No impiden que un consumidor lento siga realizando efectos después de perder su reserva. Puede haber procesamiento y efectos duplicados; no se garantiza exactly-once. Resolver esos efectos requeriría idempotencia en la lógica de negocio.

Esta implementación tampoco ofrece persistencia, coordinación entre JVM, renovación de reservas ni un límite total de memoria para cola y mapas.

## Validación y material archivado

Durante la práctica se compiló el código de producción con Kotlin 2.2.21, comprobando compatibilidad con las APIs de Java 17, y se ejecutó la demo. Se recorrieron manualmente casos de duplicados, recuperación, cola llena y confirmaciones con tokens viejos, incorrectos, repetidos y vencidos. Esas comprobaciones manuales no son una suite de aceptación mantenida en el repositorio.

La ejecución de Gradle en el entorno de trabajo quedó bloqueada al abrir un socket interno (`Operation not permitted`); se utilizó el compilador y JUnit por línea de comandos para las etapas que correspondían. No se afirma que la suite de Gradle de esta versión esté pasando.

El laboratorio [RaceLabTest.kt](src/test/kotlin/lab/RaceLabTest.kt) reproduce deliberadamente una carrera: que pase significa que consiguió mostrar el problema, no que valide el collector. Además, conserva una construcción de `Event` sin el timestamp que ahora es obligatorio; debe adaptarse antes de ejecutar `./gradlew test`.

La primera solución y sus tests están en [archive/previous-solution](archive/previous-solution). Se conservaron como referencia cuando decidimos reescribir por partes. No participan del build activo y sus pruebas no validan la API actual.

Para retomar la práctica, ver [PLAN.md](PLAN.md) y las pautas de [AGENTS.md](AGENTS.md).
