"""
CONSUMIDOR: recibe solicitudes de RabbitMQ y las procesa en PostgreSQL.

Uso:
  python consumidor.py
  python consumidor.py --simular-fallo   (provoca un fallo técnico en el primer mensaje)
"""
import argparse
import json
import time
import uuid
import warnings

import pika
import psycopg2
from psycopg2 import errors

warnings.filterwarnings("ignore", category=DeprecationWarning)

# ---------------- Configuración de conexión ----------------
RABBIT_HOST = "localhost"
RABBIT_PORT = 5672
RABBIT_USER = "admin"
RABBIT_PASS = "admin123"
COLA = "solicitudes_inscripcion"
ARGUMENTOS_COLA = {"x-queue-type": "classic"}

PG_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "inscripciones_db",
    "user": "admin",
    "password": "admin123",
}

SIMULAR_FALLO = False
fallo_ya_simulado = False
conexion_bd = None


# ---------------- Tipos de error ----------------
class RechazoNegocio(Exception):
    """La solicitud viola una regla de negocio: reintentarla no cambia el resultado."""


class FalloTecnico(Exception):
    """Error técnico recuperable: el mensaje debe volver a la cola y reintentarse."""


# ---------------- Base de datos ----------------
def obtener_conexion_bd():
    """Devuelve una conexión abierta a PostgreSQL; si se perdió, reconecta."""
    global conexion_bd
    if conexion_bd is None or conexion_bd.closed:
        try:
            conexion_bd = psycopg2.connect(**PG_CONFIG)
        except psycopg2.OperationalError:
            raise FalloTecnico("no se pudo conectar a PostgreSQL")
        conexion_bd.autocommit = False  # nosotros decidimos cuándo COMMIT o ROLLBACK
    return conexion_bd


def procesar_inscripcion(solicitud):
    """Ejecuta la inscripción como UNA transacción atómica.

    Devuelve "COMMIT" o "DUPLICADO". Lanza RechazoNegocio o FalloTecnico.
    """
    global fallo_ya_simulado
    conexion = obtener_conexion_bd()
    try:
        with conexion.cursor() as cur:
            # 1) IDEMPOTENCIA: ¿esta solicitud ya se procesó antes?
            cur.execute("SELECT 1 FROM inscripciones WHERE id = %s",
                        (solicitud["solicitud_id"],))
            if cur.fetchone():
                conexion.rollback()
                return "DUPLICADO"

            # 2) CONSULTAR CUPOS bloqueando la fila del curso
            cur.execute(
                "SELECT nombre, cupos_disponibles FROM cursos WHERE id = %s FOR UPDATE",
                (solicitud["curso_id"],),
            )
            fila = cur.fetchone()
            if fila is None:
                raise RechazoNegocio(f"el curso {solicitud['curso_id']} no existe")
            nombre_curso, cupos = fila
            print(f"            Curso '{nombre_curso}' -> cupos disponibles: {cupos}")
            if cupos <= 0:
                raise RechazoNegocio(f"el curso '{nombre_curso}' no tiene cupos disponibles")

            # 3) REGISTRAR la inscripción
            cur.execute(
                "INSERT INTO inscripciones (id, curso_id, codigo_estudiante) "
                "VALUES (%s, %s, %s)",
                (solicitud["solicitud_id"], solicitud["curso_id"],
                 solicitud["codigo_estudiante"]),
            )

            # (Opcional) fallo técnico simulado a mitad de la transacción
            if SIMULAR_FALLO and not fallo_ya_simulado:
                fallo_ya_simulado = True
                raise FalloTecnico("fallo técnico SIMULADO a mitad de la transacción")

            # 4) DESCONTAR un cupo
            cur.execute(
                "UPDATE cursos SET cupos_disponibles = cupos_disponibles - 1 WHERE id = %s",
                (solicitud["curso_id"],),
            )

        conexion.commit()  # INSERT + UPDATE se confirman juntos
        return "COMMIT"

    except errors.UniqueViolation as e:
        conexion.rollback()
        if e.diag.constraint_name == "inscripciones_pkey":
            return "DUPLICADO"  # el mismo solicitud_id llegó al mismo tiempo
        raise RechazoNegocio(
            f"el estudiante {solicitud['codigo_estudiante']} ya está inscrito en este curso")
    except (RechazoNegocio, FalloTecnico):
        conexion.rollback()
        raise
    except (psycopg2.OperationalError, psycopg2.InterfaceError):
        try:
            conexion.close()
        except Exception:
            pass
        raise FalloTecnico("se perdió la conexión con PostgreSQL")
    except Exception:
        conexion.rollback()
        raise


# ---------------- Mensajes de RabbitMQ ----------------
def validar_mensaje(cuerpo):
    """Convierte el JSON a diccionario y revisa que tenga lo necesario."""
    datos = json.loads(cuerpo)
    for campo in ("solicitud_id", "curso_id", "codigo_estudiante"):
        if campo not in datos:
            raise ValueError(f"falta el campo '{campo}'")
    uuid.UUID(str(datos["solicitud_id"]))  # debe ser un UUID válido
    datos["curso_id"] = int(datos["curso_id"])
    return datos


def al_recibir(canal, metodo, propiedades, cuerpo):
    """Se ejecuta automáticamente cada vez que llega un mensaje."""
    print("-" * 70)
    print(f"[CONSUMIDOR] Mensaje recibido: {cuerpo.decode('utf-8', errors='replace')}")

    # a) Validar el formato
    try:
        solicitud = validar_mensaje(cuerpo)
    except (ValueError, TypeError) as e:
        print(f"[RECHAZADO]  Mensaje mal formado ({e}). NACK sin reencolar.")
        canal.basic_nack(delivery_tag=metodo.delivery_tag, requeue=False)
        return

    # b) Procesar y confirmar según el resultado
    try:
        resultado = procesar_inscripcion(solicitud)
        if resultado == "DUPLICADO":
            print(f"[IDEMPOTENCIA] La solicitud {solicitud['solicitud_id']} ya fue "
                  f"procesada. Se ignora (no se inscribe dos veces). ACK.")
        else:
            print(f"[COMMIT]     Estudiante {solicitud['codigo_estudiante']} inscrito en "
                  f"el curso {solicitud['curso_id']}. Cupo descontado. ACK.")
        canal.basic_ack(delivery_tag=metodo.delivery_tag)

    except RechazoNegocio as e:
        print(f"[ROLLBACK]   Rechazo por regla de negocio: {e}.")
        print("            No se reintenta (el resultado sería el mismo). ACK.")
        canal.basic_ack(delivery_tag=metodo.delivery_tag)

    except FalloTecnico as e:
        print(f"[ROLLBACK]   Fallo técnico recuperable: {e}.")
        print("            NACK con requeue=True -> el mensaje vuelve a la cola para reintento.")
        time.sleep(3)  # espera antes de reintentar
        canal.basic_nack(delivery_tag=metodo.delivery_tag, requeue=True)

    except Exception as e:
        print(f"[ERROR]      Error inesperado: {e!r}. NACK sin reencolar.")
        canal.basic_nack(delivery_tag=metodo.delivery_tag, requeue=False)


def main():
    global SIMULAR_FALLO
    parser = argparse.ArgumentParser(description="Consumidor de solicitudes de inscripción")
    parser.add_argument("--simular-fallo", action="store_true",
                        help="provoca un fallo técnico en el primer mensaje")
    SIMULAR_FALLO = parser.parse_args().simular_fallo

    # 1. Conectarse a RabbitMQ
    credenciales = pika.PlainCredentials(RABBIT_USER, RABBIT_PASS)
    conexion = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBIT_HOST, port=RABBIT_PORT,
                                  credentials=credenciales, heartbeat=600)
    )
    canal = conexion.channel()

    # 2. Declarar la misma cola que usa el productor
    canal.queue_declare(queue=COLA, durable=True, arguments=ARGUMENTOS_COLA)

    # 3. Recibir de a UN mensaje a la vez, con confirmación MANUAL
    canal.basic_qos(prefetch_count=1)
    canal.basic_consume(queue=COLA, on_message_callback=al_recibir, auto_ack=False)

    print(f"[CONSUMIDOR] Escuchando la cola '{COLA}'. CTRL+C para salir.")
    try:
        canal.start_consuming()
    except KeyboardInterrupt:
        print("\n[CONSUMIDOR] Detenido por el usuario.")
        try:
            canal.stop_consuming()
        except Exception:
            pass
    finally:
        if conexion.is_open:
            conexion.close()
        if conexion_bd is not None and not conexion_bd.closed:
            conexion_bd.close()


if __name__ == "__main__":
    main()
