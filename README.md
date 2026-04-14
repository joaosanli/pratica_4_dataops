# workshop_streaming

Pipeline local de streaming com Kafka, Parquet, Iceberg e camadas Bronze, Silver e Gold usando o dataset de aeroportos do OpenFlights.

## Objetivo

O projeto simula um fluxo de streaming didático:

- `producer.py` lê o dataset remoto e envia os eventos em pequenos chunks para o Kafka
- `consumer_bronze.py` consome em micro-batches de 30 segundos e persiste a Bronze em Parquet
- `silver_iceberg.py` trata schema, tipagem e deduplicação para criar a Silver em Iceberg
- `gold_brazil.py` filtra apenas aeroportos do Brasil e grava a Gold em Iceberg

## Arquitetura

```text
OpenFlights airports.dat
        |
        v
   producer.py
        |
        v
Kafka topic: airports_raw
        |
        v
consumer_bronze.py
        |
        v
Bronze (Parquet)
        |
        v
silver_iceberg.py
        |
        v
Silver (Iceberg)
        |
        v
gold_brazil.py
        |
        v
Gold (Iceberg - somente Brasil)
```

## Estrutura do projeto

```text
workshop_streaming/
├── docker-compose.yml
├── requirements.txt
├── producer.py
├── consumer_bronze.py
├── silver_iceberg.py
├── gold_brazil.py
├── data/
│   ├── bronze/
│   │   └── airports/
│   └── warehouse/
└── README.md
```

## Pré-requisitos

- Python 3.10+
- Docker + Docker Compose
- Java 17+
- Apache Spark compatível com PySpark 3.5.1

## Instalação

### Linux / macOS

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Windows (PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## Subindo o Kafka

```bash
docker compose up -d
```

Para verificar se o container subiu:

```bash
docker ps
```

## Ordem de execução

### 1. Inicie o consumer da Bronze

```bash
python consumer_bronze.py
```

### 2. Em outro terminal, rode o producer

```bash
python producer.py
```

O producer envia o dataset em blocos pequenos para simular chegada gradual dos dados.

## Construindo a Silver em Iceberg

```bash
python silver_iceberg.py
```

## Construindo a Gold com aeroportos do Brasil

```bash
python gold_brazil.py
```

## Variáveis de ambiente opcionais

Você pode alterar o comportamento dos scripts usando variáveis de ambiente.

### producer.py

- `DATASET_URL`
- `TOPIC_NAME`
- `BOOTSTRAP_SERVERS`
- `CHUNK_SIZE`
- `CHUNK_INTERVAL_SECONDS`
- `RECORD_INTERVAL_SECONDS`

### consumer_bronze.py

- `TOPIC_NAME`
- `BOOTSTRAP_SERVERS`
- `GROUP_ID`
- `MICROBATCH_SECONDS`
- `POLL_TIMEOUT_MS`
- `BRONZE_PATH`

### silver_iceberg.py / gold_brazil.py

- `BRONZE_PATH`
- `WAREHOUSE_PATH`
- `ICEBERG_PACKAGE`

## O que acontece em cada camada

### Bronze

- ingestão bruta dos eventos vindos do Kafka
- persistência em arquivos Parquet
- manutenção dos campos originais do evento
- adição de metadados de ingestão (`bronze_ingestion_time` e `bronze_batch_id`)

### Silver

- leitura dos arquivos Parquet da Bronze
- tratamento de tipos numéricos e timestamps
- deduplicação por `airport_id`, mantendo o evento mais recente
- gravação em tabela Iceberg `local.silver.airports`

### Gold

- leitura da Silver
- filtro de `country = Brazil`
- gravação em tabela Iceberg `local.gold.airports_br`

## Resultado esperado

Ao final, você terá:

- arquivos Parquet na Bronze em `data/bronze/airports`
- metadados Iceberg no warehouse local em `data/warehouse`
- tabela Silver com todos os aeroportos tratados
- tabela Gold apenas com aeroportos do Brasil

## Observações

- o consumer usa commit manual de offsets, sempre após a gravação bem-sucedida do micro-batch
- o producer cria o tópico Kafka automaticamente se ele ainda não existir
- para encerrar o consumer com segurança, use `Ctrl + C`
- a primeira execução do Spark com Iceberg pode baixar dependências Maven automaticamente
