import json
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from kafka import KafkaConsumer
import pyarrow as pa
import pyarrow.parquet as pq

TOPIC_NAME = os.getenv("TOPIC_NAME", "airports_raw")
BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "localhost:9092")
GROUP_ID = os.getenv("GROUP_ID", "airports_bronze_consumer")
MICROBATCH_SECONDS = int(os.getenv("MICROBATCH_SECONDS", "30"))
POLL_TIMEOUT_MS = int(os.getenv("POLL_TIMEOUT_MS", "1000"))
BRONZE_PATH = Path(os.getenv("BRONZE_PATH", "data/bronze/airports"))

RUNNING = True


def stop_gracefully(signum, frame):
    """Encerra o loop principal com segurança."""
    global RUNNING
    RUNNING = False


signal.signal(signal.SIGINT, stop_gracefully)
signal.signal(signal.SIGTERM, stop_gracefully)



def write_parquet_batch(records: list[dict]) -> str:
    """Grava um micro-batch na Bronze em formato Parquet."""
    BRONZE_PATH.mkdir(parents=True, exist_ok=True)

    batch_ts = datetime.now(timezone.utc)
    batch_id = batch_ts.strftime("%Y%m%dT%H%M%S")
    file_path = BRONZE_PATH / f"batch_{batch_id}.parquet"

    df = pd.DataFrame(records)
    df["bronze_ingestion_time"] = batch_ts.isoformat()
    df["bronze_batch_id"] = batch_id

    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, file_path)

    return str(file_path)



def build_consumer() -> KafkaConsumer:
    """Cria o consumer Kafka com commit manual."""
    return KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )



def should_flush(batch_started_at: float | None, records: list[dict]) -> bool:
    """Decide quando o micro-batch deve ser persistido."""
    if not records or batch_started_at is None:
        return False
    return (time.time() - batch_started_at) >= MICROBATCH_SECONDS



def main() -> None:
    """Consome mensagens do Kafka e grava a camada Bronze em micro-batches."""
    consumer = build_consumer()
    records: list[dict] = []
    batch_started_at = None

    print("Consumer Bronze iniciado. Aguardando mensagens...")

    try:
        while RUNNING:
            polled = consumer.poll(timeout_ms=POLL_TIMEOUT_MS)

            has_new_records = False
            for _, messages in polled.items():
                for message in messages:
                    if batch_started_at is None:
                        batch_started_at = time.time()
                    records.append(message.value)
                    has_new_records = True

            if has_new_records:
                print(f"Registros acumulados no micro-batch: {len(records)}")

            if should_flush(batch_started_at, records):
                file_path = write_parquet_batch(records)
                consumer.commit()
                print(
                    f"Micro-batch gravado em {file_path} com {len(records)} registros."
                )
                records = []
                batch_started_at = None
    finally:
        if records:
            file_path = write_parquet_batch(records)
            consumer.commit()
            print(
                f"Flush final realizado em {file_path} com {len(records)} registros."
            )
        consumer.close()
        print("Consumer Bronze finalizado.")


if __name__ == "__main__":
    main()
