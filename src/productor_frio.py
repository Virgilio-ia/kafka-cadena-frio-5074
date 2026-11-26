import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configuración del clúster y parámetros de simulación
BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_NAME = "telemetria-frio"
VEHICULOS = ["CAM-01", "CAM-02", "CAM-03", "CAM-04"]
TOTAL_EVENTOS = 60
NUM_ANOMALIAS = 8  # Cumple el requisito de estar entre 6 y 10 anomalías

# Coordenadas base (Sevilla / Andalucía) para simular ligero desplazamiento GPS
BASE_COORDS = {
    "CAM-01": (37.3891, -5.9845),
    "CAM-02": (36.7213, -4.4214),
    "CAM-03": (37.8882, -4.7794),
    "CAM-04": (37.1773, -3.5986),
}


def crear_productor() -> KafkaProducer:
    """Inicializa el productor de Kafka con serialización JSON y máxima fiabilidad."""
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        acks="all",  # Espera confirmación de líder e ISR antes de dar el envío por válido
        retries=3,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def generar_evento(vehiculo: str, es_anomalia: bool) -> dict:
    """Construye el diccionario JSON con la estructura exigida por FríoSur."""
    lat_base, lon_base = BASE_COORDS[vehiculo]
    # Pequeña variación aleatoria en coordenadas
    lat = round(lat_base + random.uniform(-0.02, 0.02), 4)
    lon = round(lon_base + random.uniform(-0.02, 0.02), 4)

    if es_anomalia:
        # Rotura de cadena de frío: temperatura superior a -18.0 °C
        temp_c = round(random.uniform(-17.5, -14.0), 1)
    else:
        # Rango operativo normal de congelación
        temp_c = round(random.uniform(-22.0, -18.2), 1)

    return {
        "vehiculo": vehiculo,
        "temp_c": temp_c,
        "lat": lat,
        "lon": lon,
        "timestamp_iso": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def main():
    producer = crear_productor()

    # Seleccionamos exactamente 8 posiciones aleatorias (índices 0 a 59) para inyectar anomalías
    indices_anomalias = set(random.sample(range(TOTAL_EVENTOS), NUM_ANOMALIAS))
    anomalias_emitidas = 0

    print(f"Iniciando emisión de {TOTAL_EVENTOS} eventos al topic '{TOPIC_NAME}'...\n")

    try:
        for i in range(TOTAL_EVENTOS):
            # Rotamos los camiones de forma equilibrada
            vehiculo = VEHICULOS[i % len(VEHICULOS)]
            es_anomalia = i in indices_anomalias

            evento = generar_evento(vehiculo, es_anomalia)
            if evento["temp_c"] > -18.0:
                anomalias_emitidas += 1

            # Enviamos usando 'vehiculo' como clave de partición
            futuro = producer.send(
                topic=TOPIC_NAME,
                key=vehiculo,
                value=evento,
            )

            # Esperamos metadatos del broker para obtener partición y offset reales
            record_metadata = futuro.get(timeout=10)

            etiqueta = " [ALERTA FRÍO]" if evento["temp_c"] > -18.0 else ""
            print(
                f"[{i+1:02d}/{TOTAL_EVENTOS}] Vehículo: {vehiculo} | "
                f"Temp: {evento['temp_c']:>5.1f} °C | "
                f"Partición: {record_metadata.partition} | "
                f"Offset: {record_metadata.offset}{etiqueta}"
            )

            time.sleep(0.5)

    except KafkaError as e:
        print(f"Error al publicar en Kafka: {e}")
    finally:
        producer.flush()
        producer.close()

    print("\n--- RESUMEN DE EMISIÓN ---")
    print(f"Total eventos enviados: {TOTAL_EVENTOS}")
    print(f"Total anomalías emitidas (> -18.0 °C): {anomalias_emitidas}")


if __name__ == "__main__":
    main()