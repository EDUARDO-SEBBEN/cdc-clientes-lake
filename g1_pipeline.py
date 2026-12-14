"""Debezium JSON sem schema -> Parquet bronze, por data do evento."""
import json
import os
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from io import BytesIO
from zoneinfo import ZoneInfo

SP = ZoneInfo("America/Sao_Paulo")
TOPICO = "sarandi.public.clientes_lake"
PREFIXO = "bronze/cdc/clientes_lake/"
CAMPOS = ["id", "nome_completo", "dt_cadastro", "dt_ultima_compra", "total_gasto", "qtd_compra"]


def normalizar(raw):
    e = json.loads(raw)
    op = e["op"]
    if op not in ("r", "c", "u", "d"):
        raise ValueError(op)
    registro = e["before"] if op == "d" else e["after"]
    ts = int(e["ts_ms"])
    linha = dict(op=op, lsn=int(e["source"]["lsn"]), ts_ms=ts, id=int(registro["id"]))
    linha["dt"] = datetime.fromtimestamp(ts / 1000, SP).date().isoformat()
    if op != "d":
        dia, micros, total = (registro[k] for k in CAMPOS[2:5])
        linha.update(nome_completo=registro["nome_completo"], qtd_compra=registro["qtd_compra"],
                     dt_cadastro=None if dia is None else date(1970, 1, 1) + timedelta(days=dia),
                     dt_ultima_compra=None if micros is None else
                     datetime(1970, 1, 1) + timedelta(microseconds=micros),
                     total_gasto=None if total is None else Decimal(total))
    return linha


def cliente_s3(endpoint):
    import boto3
    from botocore.config import Config
    return boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1",
                        aws_access_key_id=os.environ["ALARIK_ACCESS_KEY"],
                        aws_secret_access_key=os.environ["ALARIK_SECRET_KEY"],
                        config=Config(s3={"addressing_style": "path"},
                                      request_checksum_calculation="when_required",
                                      response_checksum_validation="when_required"))


def esquema():
    import pyarrow as pa
    return pa.schema(list(zip(["op", "lsn", "ts_ms"] + CAMPOS,
                              [pa.string(), pa.int64(), pa.int64(), pa.int32(), pa.string(),
                               pa.date32(), pa.timestamp("us"), pa.decimal128(15, 2), pa.int32()])))


def salvar(s3, chave, tabela):
    import pyarrow.parquet as pq
    buf = BytesIO()
    pq.write_table(tabela, buf, compression="snappy")
    s3.put_object(Bucket="datalake", Key=chave, Body=buf.getvalue())


def main():
    import pyarrow as pa
    from pyflink.common import Types, Time, WatermarkStrategy
    from pyflink.common.serialization import SimpleStringSchema
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
    from pyflink.datastream.functions import ProcessWindowFunction
    from pyflink.datastream.window import TumblingProcessingTimeWindows

    class Gravar(ProcessWindowFunction):
        def open(self, runtime_context):
            self.s3 = cliente_s3("http://alarik:8080")

        def process(self, key, context, elements):
            tabela = pa.Table.from_pylist(list(elements), schema=esquema())
            chave = f"{PREFIXO}dt={key}/eventos-{time.time_ns() // 1000000}.parquet"
            salvar(self.s3, chave, tabela)
            yield chave

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    source = (KafkaSource.builder().set_bootstrap_servers("kafka:9092")
              .set_topics(TOPICO).set_group_id("clientes-bronze")
              .set_starting_offsets(KafkaOffsetsInitializer.earliest())
              .set_value_only_deserializer(SimpleStringSchema()).build())
    (env.from_source(source, WatermarkStrategy.no_watermarks(), "Debezium")
     .map(normalizar).key_by(lambda e: e["dt"], key_type=Types.STRING())
     .window(TumblingProcessingTimeWindows.of(Time.seconds(30)))
     .process(Gravar(), output_type=Types.STRING()).print())
    env.execute("Clientes Lake | Kafka para bronze")


if __name__ == "__main__":
    main()
