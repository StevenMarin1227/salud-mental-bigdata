from kafka import KafkaProducer
import json
import time
import random

# 🔹 Configuración del producer
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# 🔹 Datos basados en tu dataset real
diagnosticos = [
    "Episodio depresivo grave",
    "Trastorno mixto de ansiedad y depresión",
    "Esquizofrenia no especificada",
    "Trastorno afectivo bipolar",
    "Episodio depresivo moderado"
]

grupos_etarios = [
    "Menor a 1",
    "De 1 a 4",
    "De 5 a 9",
    "De 10 a 14",
    "De 15 a 19",
    "De 20 a 49",
    "De 50 a 64",
    "65 Y MAS"
]

anios = [2022, 2023]

# 🔹 Simulación continua
while True:
    data = {
        "diagnostico_ingreso": random.choice(diagnosticos),
        "grupo_etario": random.choice(grupos_etarios),
        "casos": random.randint(1, 10),
        "anio_diagnostico": random.choice(anios),
        "timestamp": int(time.time())
    }

    # 🔹 Enviar a Kafka
    producer.send("salud_mental_topic", value=data)

    print(f"📤 Enviado: {data}")

    time.sleep(1)