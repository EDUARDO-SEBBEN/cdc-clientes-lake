from datetime import datetime
from decimal import Decimal
from io import BytesIO
from pathlib import Path
from g1_pipeline import SP, PREFIXO, CAMPOS, cliente_s3, esquema, salvar

CONSULTA = "SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake"


def ler(s3):
    import pandas as pd
    import pyarrow.parquet as pq
    paginas = s3.get_paginator("list_objects_v2").paginate(Bucket="datalake", Prefix=PREFIXO)
    partes = []
    for pagina in paginas:
        for item in pagina.get("Contents", []):
            if item["Key"].endswith(".parquet"):
                obj = s3.get_object(Bucket="datalake", Key=item["Key"])
                partes.append(pq.read_table(BytesIO(obj["Body"].read())).to_pandas())
    return pd.concat(partes, ignore_index=True) if partes else None


def reconstruir(df):
    ultimos = (df.assign(prioridade=df.op.map({"r": 0, "c": 1, "u": 2, "d": 3}))
               .sort_values(["lsn", "ts_ms", "prioridade"], kind="stable")
               .drop_duplicates("id", keep="last"))
    return ultimos.loc[ultimos.op != "d", CAMPOS].sort_values("id").reset_index(drop=True)


def validar(con, fase="manual", df=None):
    import pyarrow as pa
    import pyarrow.parquet as pq
    s3 = cliente_s3("http://localhost:9000")
    if df is None:
        df = ler(s3)
    if df is None:
        raise RuntimeError("Bronze vazia")
    atual = reconstruir(df)
    schema = pa.schema([esquema().field(k) for k in CAMPOS])
    tabela = pa.Table.from_pandas(atual, schema=schema, preserve_index=False)
    chave = f"silver/clientes_lake/dt={datetime.now(SP):%Y-%m-%d}/clientes.parquet"
    salvar(s3, chave, tabela)
    salvo = pq.read_table(BytesIO(s3.get_object(Bucket="datalake", Key=chave)["Body"].read()))
    totais = (len(salvo), sum((v for v in salvo["total_gasto"].to_pylist() if v is not None),
                              Decimal("0.00")))
    pg = con.execute(CONSULTA).fetchone()
    linhas = con.execute("SELECT * FROM public.clientes_lake ORDER BY id").fetchall()
    igual = [tuple(r[k] for k in CAMPOS) for r in salvo.to_pylist()] == linhas
    texto = (f"{fase} | {chave}\nBronze: {df.op.value_counts().to_dict()}\n"
             f"{CONSULTA}\nPostgreSQL: {pg[0]} | {pg[1]}\nSilver: {totais[0]} | {totais[1]}\n"
             f"Seis campos iguais em todos os registros: {igual}\n")
    print(texto)
    Path(f"outputs/validacao_{fase}.txt").write_text(texto, encoding="utf8")
    if pg != totais or not igual:
        raise ValueError("Divergência na reconciliação")


if __name__ == "__main__":
    import psycopg
    with psycopg.connect(host="127.0.0.1", port=5434, user="admin", dbname="bigdata") as conn:
        validar(conn)
