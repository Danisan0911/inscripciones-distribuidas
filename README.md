# Sistema de inscripción a cursos electivos — Transacciones distribuidas

Sistema distribuido que procesa solicitudes de inscripción a cursos electivos usando
**mensajería asíncrona** (RabbitMQ) y **transacciones locales** (PostgreSQL), con la
lógica de negocio en **Python** y los servicios orquestados con **Docker**.

## Arquitectura

```
productor.py  --(JSON)-->  RabbitMQ                     -->  consumidor.py  --(BEGIN / COMMIT / ROLLBACK)-->  PostgreSQL
(genera la                 cola durable                      (valida cupos,                                   cursos
 solicitud)                "solicitudes_inscripcion"  <--     idempotencia)                                   inscripciones
                                                       ACK / NACK
```

| Componente | Función |
|---|---|
| `productor.py` | Crea la solicitud (UUID, curso, estudiante) y la publica como mensaje persistente. No espera respuesta. |
| RabbitMQ | Middleware de mensajería: guarda los mensajes en la cola durable hasta que el consumidor los confirme. |
| `consumidor.py` | Toma un mensaje a la vez y ejecuta la inscripción en una transacción atómica, con confirmación manual (ACK/NACK). |
| PostgreSQL | Persistencia: tablas `cursos` e `inscripciones`. |

## Decisiones de diseño

- **Idempotencia:** el `solicitud_id` (UUID) del mensaje es la llave primaria de `inscripciones`. Si el mismo mensaje llega dos veces, se detecta y no se inscribe de nuevo.
- **Atomicidad:** insertar la inscripción y descontar el cupo ocurren en la misma transacción: `COMMIT` de ambas o `ROLLBACK` de ambas.
- **Concurrencia:** `SELECT ... FOR UPDATE` bloquea la fila del curso mientras se valida el cupo.
- **ACK manual (`auto_ack=False`)**, con `prefetch_count=1`:

| Situación | Transacción | Confirmación | ¿Se reintenta? |
|---|---|---|---|
| Inscripción exitosa | COMMIT | `basic_ack` | — |
| Mensaje duplicado (mismo UUID) | sin cambios | `basic_ack` | No |
| Regla de negocio (sin cupos, curso inexistente, estudiante ya inscrito) | ROLLBACK | `basic_ack` | No |
| Mensaje mal formado | — | `basic_nack(requeue=False)` | No |
| Fallo técnico recuperable (BD caída, conexión perdida) | ROLLBACK | `basic_nack(requeue=True)` | Sí |

## Archivos

| Archivo | Descripción |
|---|---|
| `docker-compose.yml` | Levanta PostgreSQL 16 y RabbitMQ 3.13 (con panel web) |
| `init.sql` | Crea las tablas y registra 3 cursos (uno sin cupos) |
| `requirements.txt` | Dependencias de Python (pika, psycopg2-binary) |
| `productor.py` | Publica solicitudes de inscripción |
| `consumidor.py` | Procesa las solicitudes en PostgreSQL |

## Cómo ejecutarlo (Windows / PowerShell)

1. Requisitos: Docker Desktop, Python 3 y Git.
2. Entorno virtual y dependencias:
   ```
   python -m venv venv
   .\venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```
3. Levantar los servicios:
   ```
   docker compose up -d
   docker compose ps
   ```
   - Panel de RabbitMQ: http://localhost:15672 (usuario `admin`, clave `admin123`)
   - PostgreSQL: `localhost:5432`, base `inscripciones_db`, usuario `admin`, clave `admin123`
4. Ejecutar (en dos terminales):
   ```
   python consumidor.py
   python productor.py --curso 1 --estudiante 2026001
   ```
5. Ver el estado de la base de datos:
   ```
   docker exec -it inscripciones_postgres psql -U admin -d inscripciones_db -c "SELECT * FROM cursos ORDER BY id;" -c "SELECT * FROM inscripciones ORDER BY fecha_registro;"
   ```
6. Reiniciar desde cero (borra los datos y vuelve a ejecutar `init.sql`):
   ```
   docker compose down -v
   docker compose up -d
   ```

## Escenarios de prueba

| Escenario | Comando del productor | Resultado esperado |
|---|---|---|
| 1. COMMIT | `python productor.py --curso 1 --estudiante 2026001` | Inscripción registrada y cupo descontado |
| 2. Sin cupos (ROLLBACK) | `python productor.py --curso 3 --estudiante 2026002` | Rechazo por regla de negocio, sin cambios en la BD |
| 3. Asíncrono | Consumidor apagado + varias publicaciones | Los mensajes esperan en la cola (Ready) y se procesan al encender el consumidor |
| 4. Idempotencia | `python productor.py --curso 2 --estudiante 2026003 --repetir 2` | El segundo mensaje se detecta como duplicado |
| Extra: fallo técnico | `python consumidor.py --simular-fallo` | ROLLBACK, NACK con reintento y luego COMMIT |
