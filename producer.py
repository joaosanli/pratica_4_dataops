import csv
import io
import json
import os
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

DATASET_URL = os.getenv(
    "DATASET_URL",
    "https://raw.githubusercontent.com/jpatokal/openflights/master/data/airports.dat",
)
TOPIC_NAME = os.getenv("TOPIC_NAME", "airports_raw")
BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "localhost:9092")
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", "25"))
CHUNK_INTERVAL_SECONDS = float(os.getenv("CHUNK_INTERVAL_SECONDS", "5"))
RECORD_INTERVAL_SECONDS = float(os.getenv("RECORD_INTERVAL_SECONDS", "0.15"))

COLUMNS = [
    "airport_id",
    "name",
    "city",
    "country",
    "iata",
    "icao",
    "latitude",
    "longitude",
    "altitude",
    "timezone",
    "dst",
    "tz_database_timezone",
    "type",
    "source",
]


def normalize_value(value: str):
    """Converte o marcador de nulo do dataset para None."""
    if value == r"\N":
        return None
    return value



def ensure_topic_exists() -> None:
    """Cria o tópico Kafka caso ele ainda não exista."""
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS, client_id="producer-admin")
    try:
        admin.create_topics(
            new_topics=[
                NewTopic(name=TOPIC_NAME, num_partitions=1, replication_factor=1)
            ],
            validate_only=False,
        )
        print(f"Tópico '{TOPIC_NAME}' criado com sucesso.")
    except TopicAlreadyExistsError:
        print(f"Tópico '{TOPIC_NAME}' já existe.")
    finally:
        admin.close()



def chunked(iterable, chunk_size: int):
    """Agrupa um iterável em blocos de tamanho fixo."""
    chunk = []
    for item in iterable:
        chunk.append(item)
        if len(chunk) == chunk_size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk



def load_dataset_rows():
    """Lê o dataset remoto e devolve linhas normalizadas."""
    response = requests.get(DATASET_URL, timeout=60)
    response.raise_for_status()

    reader = csv.reader(io.StringIO(response.text))
    for row in reader:
        if len(row) != len(COLUMNS):
            continue

        payload = {
            column: normalize_value(value)
            for column, value in zip(COLUMNS, row)
        }
        payload["event_time"] = datetime.now(timezone.utc).isoformat()
        yield payload



def main() -> None:
    """Publica o dataset em pequenos blocos para simular streaming."""
    ensure_topic_exists()

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: str(key).encode("utf-8"),
    )

    total_sent = 0

    try:
        for chunk_number, records_chunk in enumerate(
            chunked(load_dataset_rows(), CHUNK_SIZE),
            start=1,
        ):
            print(f"\nEnviando chunk {chunk_number} com {len(records_chunk)} registros...")

            for record_index, record in enumerate(records_chunk, start=1):
                record["chunk_number"] = chunk_number
                record["chunk_position"] = record_index

                producer.send(
                    TOPIC_NAME,
                    key=record["airport_id"],
                    value=record,
                )
                total_sent += 1
                print(
                    f"sent airport_id={record['airport_id']} "
                    f"chunk={chunk_number} pos={record_index}"
                )
                time.sleep(RECORD_INTERVAL_SECONDS)

            producer.flush()
            print(
                f"Chunk {chunk_number} enviado com sucesso. "
                f"Total acumulado: {total_sent}"
            )
            time.sleep(CHUNK_INTERVAL_SECONDS)
    finally:
        producer.close()

    print(f"\nEnvio concluído. Total de registros enviados: {total_sent}")


if __name__ == "__main__":
    main()
