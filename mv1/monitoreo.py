import json
import os
import sys
import time

import grpc

# Generados desde proto/cliente.proto
import cliente_pb2 as pb
import cliente_pb2_grpc as rpc

# Solo necesario en modo RABBIT
try:
    import pika
except Exception:
    pika = None


CLIENT_ADDR = os.getenv("CLIENT_ADDR", "10.10.31.32:50053")
MODE = os.getenv("MODE", "FAKE").upper()          # FAKE | RABBIT
AMQP_URL = os.getenv("AMQP_URL", "amqp://guest:guest@10.10.31.32:5672/")
AMQP_QUEUE = os.getenv("AMQP_QUEUE", "reservas_status")


def push_update(update_dict):
    """Envía un Update al servidor gRPC del Cliente."""
    channel = grpc.insecure_channel(CLIENT_ADDR)
    stub = rpc.ClientUpdatesStub(channel)

    # Mapeo dict -> pb.Update (rellena sólo los campos presentes)
    upd = pb.Update(
        name=update_dict.get("name", ""),
        party_size=int(update_dict.get("party_size", 0)),
        requested_zone=update_dict.get("requested_zone", ""),
        status=update_dict.get("status", ""),
        reason=update_dict.get("reason", ""),
        table_id=update_dict.get("table_id", ""),
        table_capacity=int(update_dict.get("table_capacity", 0)) if update_dict.get("table_capacity") else 0,
        table_zone=update_dict.get("table_zone", ""),
        with_modifications=bool(update_dict.get("with_modifications", False)),
    )
    ack = stub.NotifyUpdate(upd)
    print("[monitoreo] ACK del cliente:", ack)


def run_fake_once():
    """Modo FAKE: envía dos ejemplos (éxito y falla)."""
    print("[monitoreo] MODO FAKE → enviando ejemplos al cliente en", CLIENT_ADDR)

    exito = {
        "name": "Pedro Picapiedra",
        "party_size": 4,
        "requested_zone": "interior",
        "status": "exitosa",
        "table_id": "mesa-04",
        "table_capacity": 8,
        "table_zone": "interior",
        "with_modifications": False,
    }
    fail = {
        "name": "Juan Perez",
        "party_size": 8,
        "requested_zone": "fumadores",
        "status": "fallida",
        "reason": "No hay mesas con esa capacidad disponibles",
    }

    push_update(exito)
    time.sleep(0.2)
    push_update(fail)


def run_rabbit_consumer():
    if pika is None:
        print("[monitoreo] ERROR: pika no está instalado. pip install pika", file=sys.stderr)
        sys.exit(1)

    print("[monitoreo] MODO RABBIT → conectando a", AMQP_URL, "cola:", AMQP_QUEUE)
    params = pika.URLParameters(AMQP_URL)
    connection = pika.BlockingConnection(params)
    channel = connection.channel()
    channel.queue_declare(queue=AMQP_QUEUE, durable=False)

    def on_message(ch, method, properties, body):
        try:
            msg = json.loads(body.decode("utf-8"))
            print("[monitoreo] recibido:", msg)
            push_update(msg)
        except Exception as e:
            print("[monitoreo] error procesando mensaje:", e, "body:", body, file=sys.stderr)
        finally:
            ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=AMQP_QUEUE, on_message_callback=on_message)
    print("[monitoreo] esperando mensajes (CTRL+C para salir)")
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\n[monitoreo] detenido por usuario")
        channel.stop_consuming()
    finally:
        connection.close()


if __name__ == "__main__":
    if MODE == "FAKE":
        run_fake_once()
    elif MODE == "RABBIT":
        run_rabbit_consumer()
    else:
        print("[monitoreo] MODE inválido, usa FAKE o RABBIT", file=sys.stderr)
        sys.exit(2)
