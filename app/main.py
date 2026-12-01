import os
import json
import requests
from datetime import datetime, timezone
from pymongo import MongoClient
from kafka import KafkaProducer, KafkaConsumer

# Variables cargadas automáticamente desde el .env por Docker Compose
ESIOS_API_KEY = os.getenv("ESIOS_API_KEY")
MONGO_URI = os.getenv("MONGO_URI")
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC = "ree_energia"

# Conexiones
mongo_client = MongoClient(MONGO_URI)
db = mongo_client["energia_db"]
coleccion = db["ingesta_ree"]

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def consultar_apidatos_ree():
    """API pública de REData (no requiere API Key)"""
    url = "https://apidatos.ree.es/es/datos/generacion/estructura-generacion"
    params = {
        "start_date": "2026-12-01T00:00",
        "end_date": "2026-12-01T23:59",
        "time_trunc": "hour"
    }
    resp = requests.get(url, params=params, timeout=15)
    resp.raise_for_status()
    return {"fuente": "apidatos_ree", "timestamp": datetime.now(timezone.utc).isoformat(), "datos": resp.json()}

def consultar_esios():
    """API privada de ESIOS (requiere cabecera x-api-key)"""
    if not ESIOS_API_KEY:
        raise ValueError("Falta la variable ESIOS_API_KEY en el archivo .env")

    # Ejemplo: Indicador 1001 (PVPC T. 2.0TD)
    url = "https://api.esios.ree.es/indicators/1001"
    headers = {
        "Accept": "application/json; application/vnd.esios-api-v1+json",
        "Content-Type": "application/json",
        "x-api-key": ESIOS_API_KEY
    }
    resp = requests.get(url, headers=headers, timeout=15)
    resp.raise_for_status()
    return {"fuente": "esios_ree", "timestamp": datetime.now(timezone.utc).isoformat(), "datos": resp.json()}

if __name__ == "__main__":
    # 1. Extraer y enviar a Kafka
    try:
        datos_ree = consultar_apidatos_ree()
        producer.send(TOPIC, datos_ree)
        print("Datos de apidatos.ree.es enviados a Kafka.")

        datos_esios = consultar_esios()
        producer.send(TOPIC, datos_esios)
        print("Datos de api.esios.ree.es enviados a Kafka.")

        producer.flush()
    except Exception as e:
        print(f"Error en la extracción: {e}")

    # 2. Consumir de Kafka y guardar en MongoDB
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[KAFKA_BROKER],
        auto_offset_reset="earliest",
        group_id="grupo_ingesta_ree",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=5000
    )

    for msg in consumer:
        res = coleccion.insert_one(msg.value)
        print(f"Documento de '{msg.value['fuente']}' guardado en MongoDB con ID: {res.inserted_id}")