# Event collector · Interview notes

## Questions and agreed answers

| Question | Decision | Example |
| --- | --- | --- |
| Vigencia | Desde que el collector acepta publish; vencido al cumplir el plazo | E1 publicado a 00:00 vence a 00:10 |
| Lease | 30 segundos por defecto, configurable | Sin ack, otro consumidor puede reservar E1 al vencer |
| Confirmación | Requiere token actual y plazos vigentes | Token de C1 no puede confirmar una reserva posterior de C2 |
| Capacidad | Pendientes más reservas; rechazo inmediato | Reservar o recuperar no libera un lugar |
| IDs | Únicos por nueva publicación; sin deduplicación adicional | Los reintentos mantienen el mismo ID y hora original |

## Scope and assumptions

Implementación completa solicitada el 10 de diciembre de 2026. Una JVM, memoria local, utilidades estándar de concurrencia y procesamiento fuera del monitor. Cierre inmediato y explícito. Tiempo de espera monotónico separado de Clock para validez y leases.

## Implementation steps

1. Tests de publicación, reserva, ack y capacidad; comprobar fallo por API inexistente y agregar implementación mínima.
2. Tests de vigencia, recuperación y tokens; comprobar siete fallos funcionales y hacerlos pasar.
3. Tests concurrentes, esperas, cierre e integración con scheduler; comprobar cinco fallos funcionales y hacerlos pasar.
4. Demo ejecutable y documentación; verificación completa y revisión de límites.

## Tests and failure cases

Tests JUnit 5 con reloj controlable, barreras/latches y tiempos acotados. Incluyen un solo evento reclamado por dos consumidores, productores contra la capacidad, ack viejo contra recuperación, expiración exacta, reintentos sin renovar antigüedad y consumidores procesando eventos diferentes al mismo tiempo.

## Limitations and follow-ups

Sin persistencia ni exactly-once. Efectos de consumidores cuyo lease venció requieren idempotencia o fencing fuera del collector. Limpieza O(capacidad); capacidad por cantidad de eventos. Ver README para la explicación y el camino a un entorno distribuido.
