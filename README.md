# Migración de Ingestión Batch a Event Streaming con Apache Kafka 4.0 (KRaft)

**Ciclo Formativo:** Curso de Especialización en Inteligencia Artificial y Big Data (RD 279/2021)  
**Módulo Profesional:** 5074 – Sistemas de Big Data (RA1 y RA4)  
**Caso de Estudio:** FríoSur Logística S. L. – Telemetría y alertas en tiempo real de cadena de frío  

---

## 1. Estructura del Proyecto

```text
kafka-cadena-frio-5074/
├── docker-compose.yml              # Despliegue de Apache Kafka 4.0.0 (KRaft modo combinado)
├── requirements.txt                # Dependencias Python (kafka-python-ng)
├── README.md                       # Guía de despliegue y análisis arquitectónico
├── src/
│   ├── productor_frio.py           # Emisor de telemetría (60 eventos/tanda, 8 anomalías)
│   └── consumidor_alertas.py       # Consumidor en grupo con commit manual y log en disco
└── evidencias/
    ├── E1_topic_describe.txt       # Metadatos del topic telemetria-frio (3 particiones)
    ├── E2_productor_salida.txt     # Traza de emisión y enrutamiento determinista por clave
    ├── E3A_group_antes_fallo.txt   # Reparto inicial de particiones entre 2 consumidores
    ├── E3B_group_despues_fallo.txt # Reequilibrio tras caída de consumidor y LAG=0
    └── alertas_detectadas.log      # Registro persistente de roturas de cadena de frío
```

---

## 2. Guía de Reproducción del Entorno

### Prerrequisitos
- Docker Desktop / Docker Engine con soporte para Docker Compose v2.
- Python 3.10 o superior.

### Paso 1: Levantar Apache Kafka 4.0 (KRaft)
```bash
docker compose up -d
```

### Paso 2: Crear e inspeccionar el Topic `telemetria-frio`
```bash
docker exec -it kafka-friosur /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic telemetria-frio --partitions 3 --replication-factor 1

docker exec -it kafka-friosur /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe --topic telemetria-frio
```

### Paso 3: Configurar el entorno Python e instalar dependencias
```bash
python -m venv .venv

# Windows (PowerShell):
.venv\Scripts\Activate.ps1
# Linux / macOS:
# source .venv/bin/activate

pip install -r requirements.txt
```

### Paso 4: Ejecutar consumidores, productor y prueba de reequilibrio (*Rebalance*)
1. Abrir **dos terminales** y ejecutar en ambas el consumidor dentro del grupo `grupo-alertas-frio`:
   ```bash
   python src/consumidor_alertas.py
   ```
2. En una **tercera terminal**, inspeccionar el reparto de particiones (2 y 1) antes del fallo:
   ```bash
   docker exec -it kafka-friosur /opt/kafka/bin/kafka-consumer-groups.sh \
     --bootstrap-server localhost:9092 \
     --describe --group grupo-alertas-frio
   ```
3. Iniciar el productor desde la tercera terminal:
   ```bash
   python src/productor_frio.py
   ```
4. A mitad de la emisión (~mensaje 25–30), detener uno de los consumidores pulsando `Ctrl + C` y volver a ejecutar `--describe` al finalizar para comprobar que el consumidor superviviente asume las **3 particiones** con `LAG = 0`.

> **Verificación de integridad:** Durante las pruebas documentadas se ejecutaron 3 tandas completas de 60 eventos (180 mensajes totales: `CAM-03` en Partición 0, `CAM-02` y `CAM-04` en Partición 1, `CAM-01` en Partición 2), registrándose exactamente **24 alertas** (`3 × 8`) en `evidencias/alertas_detectadas.log` con `LAG = 0` final.

---

## 3. Análisis Arquitectónico

### 3.1. HDFS frente a Kafka: Solución al *Small Files Problem*
En HDFS, el *NameNode* mantiene en memoria RAM los metadatos de cada fichero y bloque (~150 bytes/objeto), saturándose al recibir miles de pequeños ficheros CSV por minuto [2]. Kafka elimina este problema sustituyendo los ficheros individuales por un **registro secuencial e inmutable (*append-only commit log*)** por partición, escribiendo los eventos de forma continua en segmentos grandes en disco mediante *Page Cache* con latencia de milisegundos [1]. Posteriormente, un motor como Spark puede consumir el flujo y consolidarlo en ficheros **Parquet** grandes (128–256 MB) antes de volcarlos en HDFS.

### 3.2. Claves de partición, orden cronológico y 4.ª instancia consumidora
- **Sin parámetro `key`:** Kafka solo garantiza el orden cronológico **dentro de una misma partición** [1]. Sin clave (`vehiculo`), los eventos se repartirían por lotes (*sticky/round-robin*) entre las 3 particiones, dispersando las lecturas de un mismo camión y rompiendo su secuencia temporal.
- **4.ª instancia con 3 particiones:** Cada partición solo puede ser leída por **un único consumidor activo** del mismo *Consumer Group* a la vez [1]. Al haber 3 particiones y 4 consumidores, 3 instancias procesarán 1 partición cada una y la **4.ª quedará inactiva en reserva (*idle/standby*)**, asumiendo una partición automáticamente si cae cualquiera de las otras tres.

### 3.3. Puente hacia Apache Spark Structured Streaming en red Docker
Dentro de la red Docker, un contenedor de Spark no puede conectar a `localhost:9092` (apunta a sí mismo), mientras que los scripts Python del anfitrión sí necesitan `localhost:9092`. Para que ambos coexistan en `docker-compose.yml`, se definen **dos *listeners* diferenciados** (uno interno para Docker y otro externo para el host) [1]:

```yaml
environment:
  KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:29092,PLAINTEXT_HOST://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
  KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
  KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
  KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
```

---

## 4. Referencias (Formato IEEE)

- [1] Apache Software Foundation, “Apache Kafka Documentation”, *Apache Kafka*. [En línea]. Disponible en: https://kafka.apache.org/documentation/
- [2] Apache Software Foundation, “HDFS Architecture Guide”, *Apache Hadoop Documentation*. [En línea]. Disponible en: https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html