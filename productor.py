"""
PRODUCTOR: genera solicitudes de inscripción y las publica en RabbitMQ.

Ejemplos de uso:
  python productor.py --curso 1 --estudiante 2026001
  python productor.py --curso 2 --estudiante 2026003 --repetir 2
"""
import argparse   # leer los parámetros escritos en la terminal
import json       # convertir datos de Python a texto JSON
import uuid       # generar identificadores únicos (UUID)
from datetime import datetime

import pika       # cliente de RabbitMQ

# ---------------- Configuración de conexión ----------------
RABBIT_HOST = "localhost"
RABBIT_PORT = 5672
RABBIT_USER = "admin"
RABBIT_PASS = "admin123"
COLA = "solicitudes_inscripcion"
ARGUMENTOS_COLA = {"x-queue-type": "classic"}  # igual a como se creó en el panel


def conectar():
    """Abre la conexión con RabbitMQ usando usuario y contraseña."""
    credenciales = pika.PlainCredentials(RABBIT_USER, RABBIT_PASS)
    parametros = pika.ConnectionParameters(
        host=RABBIT_HOST, port=RABBIT_PORT, credentials=credenciales
    )
    return pika.BlockingConnection(parametros)


def crear_solicitud(curso_id, codigo_estudiante, solicitud_id=None):
    """Arma el mensaje (un diccionario) con un UUID único por solicitud."""
    return {
        "solicitud_id": solicitud_id or str(uuid.uuid4()),
        "curso_id": curso_id,
        "codigo_estudiante": codigo_estudiante,
        "fecha_solicitud": datetime.now().isoformat(timespec="seconds"),
    }


def publicar(canal, solicitud):
    """Publica el mensaje en la cola como mensaje PERSISTENTE."""
    canal.basic_publish(
        exchange="",                 # exchange por defecto
        routing_key=COLA,            # nombre de la cola destino
        body=json.dumps(solicitud, ensure_ascii=False),
        properties=pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,  # se guarda en disco
            content_type="application/json",
            message_id=solicitud["solicitud_id"],
        ),
    )


def main():
    # 1. Leer los parámetros de la terminal
    parser = argparse.ArgumentParser(description="Productor de solicitudes de inscripción")
    parser.add_argument("--curso", type=int, required=True, help="id del curso (1, 2 o 3)")
    parser.add_argument("--estudiante", required=True, help="código del estudiante")
    parser.add_argument("--id", dest="solicitud_id", help="UUID de la solicitud (opcional)")
    parser.add_argument("--repetir", type=int, default=1,
                        help="publica el MISMO mensaje N veces (prueba de idempotencia)")
    args = parser.parse_args()

    # 2. Conectarse a RabbitMQ y abrir un canal
    conexion = conectar()
    canal = conexion.channel()

    # 3. Declarar la cola (si no existe la crea; si ya existe, verifica que sea igual)
    canal.queue_declare(queue=COLA, durable=True, arguments=ARGUMENTOS_COLA)

    # 4. Crear la solicitud y publicarla (una o varias veces)
    solicitud = crear_solicitud(args.curso, args.estudiante, args.solicitud_id)
    for i in range(args.repetir):
        publicar(canal, solicitud)
        print(f"[PRODUCTOR] Mensaje {i + 1}/{args.repetir} publicado en '{COLA}':")
        print("            " + json.dumps(solicitud, ensure_ascii=False))

    # 5. Cerrar la conexión y terminar SIN esperar al consumidor
    conexion.close()
    print("[PRODUCTOR] Listo. El productor termina sin esperar al consumidor (asíncrono).")


if __name__ == "__main__":
    main()