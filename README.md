# ms-andesstay-catalog

Microservicio de catálogo de AndesStay. Administra las unidades alojables (habitaciones y cabañas), informa su disponibilidad por fechas y registra las asignaciones que le piden los demás servicios (por ejemplo, `ms-andesstay-reservations`).

- **Puerto por defecto:** 8082
- **Stack:** Java 17, Spring Boot 3.4, Spring Data JPA, PostgreSQL (AWS RDS), Spring for Apache Kafka
- **Tablas:** `as_units`, `as_allocations` y `as_catalog_processed_events` (las crean las migraciones Flyway; Hibernate solo valida con `ddl-auto: validate`)

## Autenticación interna

Las rutas se consumen con el header `X-Internal-Token`, cuyo valor debe coincidir con la variable `INTERNAL_TOKEN`. Sin el header, o con un valor distinto, el servicio responde `401`.

Reservations envía este header en sus llamadas, por lo que **ambos servicios deben usar el mismo token**.

## Configuración

| Variable | Obligatoria | Por defecto | Descripción |
|---|---|---|---|
| `CATALOG_DB_PASSWORD` | Sí | (vacío) | Contraseña de la base de datos |
| `INTERNAL_TOKEN` | Sí | (vacío) | Token compartido entre servicios. Si falta, la app no arranca |
| `CATALOG_DB_USER` | Sí | (sin valor) | Usuario de la base |
| `DB_URL` | Sí | (sin valor) | Cadena de conexión JDBC (`jdbc:postgresql://<host>:5432/andesstay`) |
| `PORT` | No | `8082` | Puerto HTTP |
| `KAFKA_BOOTSTRAP_SERVERS` | No | `localhost:29092,localhost:29093,localhost:29094` | Brokers Kafka (en AWS: IP privada del EC2 de Kafka) |
| `KAFKA_CATALOG_TOPIC` | No | `catalog-events` | Tópico donde publica |
| `KAFKA_RESERVATION_TOPIC` | No | `reservation-events` | Tópico que consume |
| `KAFKA_CATALOG_GROUP` | No | `andesstay-catalog-group` | Consumer group |
| `KAFKA_ENABLED` | No | `true` | `false` apaga productor y consumidor (pruebas sin broker) |
| `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR` | No | `3`, `3` | Particiones y réplicas de la DLT que crea el servicio |
| `DB_POOL_SIZE` | No | `5` | Conexiones máximas a PostgreSQL |

La contraseña y el token no se guardan en el repositorio: se definen como variables de entorno.

## Cómo ejecutarlo

```powershell
$env:CATALOG_DB_PASSWORD="<contraseña>"
$env:INTERNAL_TOKEN="<token compartido>"
mvn spring-boot:run
```

Kafka local: levantar el cluster de `andesstay-infraestructura` (brokers en `localhost:29092-29094`). Sin Kafka, usar `KAFKA_ENABLED=false`.

Pruebas automáticas:

```powershell
mvn test
```

## Modelos

**Unidad**

```json
{
  "id": "c61709c9-c1f7-4eff-aebb-85c91b2537e8",
  "code": "H-101",
  "type": "HABITACION",
  "description": "Habitacion de prueba",
  "nightlyRate": 50000,
  "active": true
}
```

- `type`: `HABITACION` o `CABANA`.
- `code` es único.
- `nightlyRate` debe ser al menos `0.01`.

**Asignación:** vincula una reserva con una unidad para un rango de fechas. Se identifica por el `reservationId`.

## Endpoints públicos

| Método | Ruta | Cuerpo | Respuesta |
|---|---|---|---|
| GET | `/api/catalog/units` | no lleva | `200` lista de unidades |
| GET | `/api/catalog/units/{id}` | no lleva | `200` la unidad. `404` si no existe |
| POST | `/api/catalog/units` | `code`, `type`, `description`, `nightlyRate` | `201` la unidad creada. `409` si el código está repetido. `400` si los datos son inválidos |
| PUT | `/api/catalog/units/{id}` | igual que el POST | `200` unidad actualizada. `409` si está inactiva o el código se repite. `404` si no existe |
| DELETE | `/api/catalog/units/{id}` | no lleva | `204`, desactiva la unidad (no la borra). `409` si tiene reservas activas. `404` si no existe |
| GET | `/api/catalog/available?from=&to=` | no lleva | `200` unidades activas y libres en ese período |
| GET | `/api/catalog/units/{id}/availability?from=&to=` | no lleva | `200` `{ "available": true }` o `{ "available": false }`. `404` si la unidad no existe |

Fechas `from` y `to` en formato `AAAA-MM-DD`. Si `to` no es posterior a `from`, responde `400`.

## Endpoints internos

Los usa `ms-andesstay-reservations`. No están pensados para clientes finales.

| Método | Ruta | Cuerpo | Respuesta |
|---|---|---|---|
| POST | `/internal/allocations` | `reservationId`, `unitId`, `from`, `to` | `204` asignación registrada. `409` si la unidad está ocupada en esas fechas, está inactiva, o la reserva ya está asignada con otros datos. `404` si la unidad no existe. `400` si las fechas son inválidas |
| DELETE | `/internal/allocations/{reservationId}` | no lleva | `204` libera la unidad. Si la asignación no existe, también responde `204` |

`POST /internal/allocations` es idempotente: repetir la misma solicitud (misma reserva, unidad y fechas) responde `204` sin duplicar la asignación.

## Reglas de negocio

- Una unidad **no puede asignarse** a dos reservas cuyas fechas se superponen: la segunda recibe `409`.
- Una unidad **inactiva** no aparece como disponible y no acepta asignaciones.
- **Desactivar** una unidad (`DELETE`) falla con `409` si tiene asignaciones activas.
- Los códigos de unidad no se pueden repetir (`409`).
- Al liberar una asignación (`DELETE /internal/allocations/{id}`), la unidad vuelve a quedar disponible para esas fechas.

## Eventos Kafka

Catalog **publica** los cambios de sus unidades en `catalog-events` y **consume** `reservation-events`. Reservations hace lo inverso; su README describe con detalle la configuración del cliente, que es la misma en ambos servicios.

```
CatalogService ──(UnitChanged)──> después del commit ──> KafkaCatalogPublisher ──> catalog-events ──> reservations
reservation-events ──> ReservationEventListener ──> EventValidator ──> ReservationEventHandler ──> CatalogService
```

`CatalogService` no conoce Kafka: publica un evento de dominio con `ApplicationEventPublisher` y `KafkaCatalogPublisher` lo envía con `@TransactionalEventListener(AFTER_COMMIT)`.

### Contrato `CatalogEvent` v1 (tópico `catalog-events`, clave = `unitId`)

```json
{
  "eventId": "ac7422f0-ff74-43f6-9a54-fe0ec09fefb9",
  "schemaVersion": 1,
  "eventType": "unit.created",
  "occurredAt": "2026-12-02T23:11:30.709926586Z",
  "unitId": "4af218cf-6652-4ef8-b877-913fd51164c2",
  "code": "DEMO-CLOUD-1",
  "unitType": "CABANA",
  "nightlyRate": 85000,
  "active": true,
  "reservationId": null
}
```

| `eventType` | Cuándo | `reservationId` |
|---|---|---|
| `unit.created` / `unit.updated` / `unit.deactivated` | Alta, edición o `DELETE` de la unidad | `null` |
| `unit.allocated` / `unit.released` | Asignación o liberación por una reserva | presente |

Ejemplo versionado en `src/test/resources/contracts/catalog-event.v1.json`.

### Consumo de `reservation-events` (`ReservationEvent` v1, clave = `reservationId`)

| `eventType` | Reacción |
|---|---|
| `reservation.status.cancelada`, `reservation.status.checkout` | Reconciliación: si la asignación seguía activa (por ejemplo, falló la llamada HTTP de liberación), la libera |
| `reservation.status.confirmada` | Verifica que exista la asignación activa; si no, registra una advertencia de inconsistencia |
| Otros (`reservation.created`, ...) | Solo se registran |

- **Consumer group** `andesstay-catalog-group`, `concurrency: 3`.
- **Validación** con Bean Validation; un evento inválido va directo a `reservation-events.DLT`.
- **Idempotencia**: `eventId` guardado en `as_catalog_processed_events` en la misma transacción que la reacción.
- **Errores**: 3 reintentos con backoff exponencial y luego `reservation-events.DLT` (misma partición). La DLT la crea el servicio al arrancar.
- **Observabilidad**: logs con tópico, partición, offset y `eventId`; `GET /internal/events/recent` (en el BFF, `GET /api/kafka/events/catalog`, solo ADMIN).

### Pruebas automáticas

| Prueba | Qué verifica |
|---|---|
| `EventContractTest` | Los JSON de contrato coinciden con los DTO, fechas ISO-8601 sin headers de tipo Java, eventos inválidos rechazados |
| `KafkaClientConfigTest` | Tópicos y group desde configuración, productor confiable, consumo como DTO tipado, publicación con clave `unitId` |
| `KafkaEventFlowTest` (`@EmbeddedKafka` + H2) | Publicación de cambios de unidad, reconciliación al cancelar, duplicado descartado, inválido y JSON corrupto a la DLT |

## Códigos de error

| Código | Cuándo |
|---|---|
| `400` | Datos inválidos o `to` no posterior a `from` |
| `401` | Falta el header `X-Internal-Token` o es incorrecto |
| `404` | La unidad no existe |
| `409` | Código repetido, unidad inactiva, unidad con reservas activas, o unidad ocupada en esas fechas |

El cuerpo de las respuestas de error incluye `status` y `error` (por ejemplo `Conflict`), pero no el mensaje detallado.
