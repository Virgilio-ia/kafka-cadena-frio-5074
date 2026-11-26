import json
import os
from datetime import datetime
from kafka import KafkaConsumer
from kafka.errors import KafkaError

# Configuración del consumidor y del grupo
BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_NAME = "telemetria-frio"
GROUP_ID = "grupo-alertas-frio"
UMBRAL_FRIO = -18.0
RUTA_LOG_ALERTAS = os.path.join("evidencias", "alertas_detectadas.log")


def crear_consumidor() -> KafkaConsumer:
    """Inicializa el consumidor dentro del Consumer Group con commit manual."""
    return KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,  # Obligatorio para garantizar semántica at-least-once
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        session_timeout_ms=10000,   # Detecta caídas en 10s para agilizar el rebalance
        heartbeat_interval_ms=3000,
    )


def registrar_alerta(particion: int, offset: int, evento: dict) -> None:
    """Persiste la alerta en disco de forma inmediata (append + flush)."""
    os.makedirs(os.path.dirname(RUTA_LOG_ALERTAS), exist_ok=True)
    linea = (
        f"[ALERTA] Partición: {particion} | Offset: {offset} | "
        f"Vehículo: {evento['vehiculo']} | Temp: {evento['temp_c']} °C | "
        f"Lat: {evento['lat']} | Lon: {evento['lon']} | "
        f"Timestamp: {evento['timestamp_iso']}\n"
    )
    with open(RUTA_LOG_ALERTAS, mode="a", encoding="utf-8") as f:
        f.write(linea)
        f.flush()  # Fuerza el volcado inmediato del búfer al sistema de archivos


def main():
    consumidor = crear_consumidor()
    pid = os.getpid()
    print(f"[PID {pid}] Consumidor iniciado en grupo '{GROUP_ID}'. Esperando mensajes...\n")

    try:
        for mensaje in consumidor:
            particion = mensaje.partition
            offset = mensaje.offset
            clave = mensaje.key
            datos = mensaje.value
            temp = datos["temp_c"]

            print(
                f"[PID {pid}] Partición: {particion} | Offset: {offset:<3} | "
                f"Vehículo: {clave} | Temp: {temp:>5.1f} °C"
            )

            # 1. Procesar y persistir en disco ANTES de confirmar el offset
            if temp > UMBRAL_FRIO:
                print(
                    f"   >>> ¡ALERTA DE ROTURA DE FRÍO! {clave} a {temp} °C "
                    f"(Partición {particion}, Offset {offset}) <<<"
                )
                registrar_alerta(particion, offset, datos)

            # 2. Confirmación manual (at-least-once) tras haber guardado en disco
            consumidor.commit()

    except KeyboardInterrupt:
        print(f"\n[PID {pid}] Detención manual recibida (Ctrl + C). Cerrando consumidor...")
    except KafkaError as e:
        print(f"\n[PID {pid}] Error en el consumidor de Kafka: {e}")
    finally:
        consumidor.close()
        print(f"[PID {pid}] Conexión cerrada.")


if __name__ == "__main__":
    main()