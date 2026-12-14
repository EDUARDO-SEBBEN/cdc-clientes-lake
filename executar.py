"""Laboratório descartável. Usar em host Docker limpo."""
import json
import os
import secrets
import subprocess
import time
from pathlib import Path

import psycopg
import requests
from gerar_dados import carga
from gerar_operacoes import operacoes
from g1_pipeline import TOPICO, cliente_s3
from silver_clientes import ler, validar

OUT = Path("outputs")
CONNECT = "http://localhost:8083/connectors"
FLINK = "http://localhost:8081/jobs/overview"
principal = "bigdata_docker"
lake = "bigdata_datalake_docker"


def run(*args, cwd=None):
    subprocess.run(args, cwd=cwd, check=True)


def esperar(func, limite=240):
    fim = time.monotonic() + limite
    erro = None
    while time.monotonic() < fim:
        try:
            valor = func()
            if valor:
                return valor
        except Exception as exc:
            erro = exc
        time.sleep(4)
    raise TimeoutError(func.__name__) from erro


def ambiente():
    with open("/etc/hosts") as hosts:
        if not any("kafka" in line.split() for line in hosts):
            subprocess.run(["sudo", "tee", "-a", "/etc/hosts"], input="127.0.0.1 kafka\n", text=True, check=True)
    for nome in [principal, lake]:
        if not Path(nome).exists():
            run("git", "clone", "--depth", "1", f"https://github.com/fahadkalil/{nome}.git")
    for k in ("ALARIK_ACCESS_KEY", "ALARIK_SECRET_KEY", "CDC_PASSWORD"):
        os.environ.setdefault(k, secrets.token_hex(10 if k.endswith("ACCESS_KEY") else 20))
    fl = {"environment": ["ALARIK_ACCESS_KEY", "ALARIK_SECRET_KEY"]}
    cfg = {"services": {"flink-jobmanager": fl, "flink-taskmanager": fl,
           "kafka-connect": {"environment": ["CDC_PASSWORD", "CONNECT_CONFIG_PROVIDERS=env",
           "CONNECT_CONFIG_PROVIDERS_ENV_CLASS=org.apache.kafka.common.config.provider.EnvVarConfigProvider"]}}}
    Path(principal, "cdc.json").write_text(json.dumps(cfg))
    compose = ["docker", "compose", "-f", "docker-compose.yml", "-f", "cdc.json"]
    servicos = "flink-jobmanager flink-taskmanager kafka kafka-connect kafbat-ui postgres pgweb".split()
    run(*compose, "up", "-d", "--pull", "missing", *servicos, cwd=principal)
    run("docker", "compose", "up", "-d", cwd=lake)
    for nome in ["flink-jobmanager", "flink-taskmanager"]:
        run("docker", "exec", "-u", "0", nome, "python", "-m", "pip", "install", "-q",
            "boto3>=1.36,<2", "tzdata")
    run("docker", "cp", "g1_pipeline.py", "flink-jobmanager:/opt/flink/g1_pipeline.py")
    os.environ["ADMIN_PASSWORD"] = subprocess.check_output(["docker", "exec", "alarik", "printenv", "ADMIN_PASSWORD"], text=True).strip()
    senha = subprocess.check_output(["docker", "compose", "exec", "-T", "postgres",
                                     "printenv", "POSTGRES_PASSWORD"], cwd=principal, text=True).strip()
    os.environ["PGPASSWORD"] = senha


def running():
    jobs = requests.get(FLINK, timeout=5).json()["jobs"]
    return any(j["state"] == "RUNNING" and j["tasks"]["running"] == j["tasks"]["total"]
               for j in jobs)


def main():
    OUT.mkdir(exist_ok=True)
    ambiente()
    s3 = cliente_s3("http://localhost:9000")
    esperar(lambda: s3.list_buckets())
    if any(b["Name"] == "datalake" for b in s3.list_buckets()["Buckets"]):
        raise RuntimeError("Use um ambiente novo com bucket vazio")
    s3.create_bucket(Bucket="datalake")
    con = esperar(lambda: psycopg.connect(host="127.0.0.1", port=5434, user="admin",
                                          dbname="bigdata", autocommit=True))
    with con:
        with con.transaction():
            for nome in ("01_tabela", "02_replicacao"):
                con.execute(Path(f"sql/{nome}.sql").read_text(encoding="utf8"))
            con.execute(psycopg.sql.SQL("ALTER ROLE leitor_cdc PASSWORD {}").format(
                psycopg.sql.Literal(os.environ["CDC_PASSWORD"])))
            con.execute(carga())
        print("Carga concluída")
        cfg = json.loads(Path("debezium/connector.json").read_text())
        esperar(lambda: requests.get(CONNECT, timeout=5).ok)
        resp = requests.post(CONNECT, json=cfg, timeout=60)
        resp.raise_for_status()
        url = CONNECT + "/" + cfg["name"]
        def conectado():
            info = requests.get(url + "/status", timeout=5).json()
            (OUT / "status.json").write_text(json.dumps({
                "connector": info["connector"]["state"],
                "tasks": [a["state"] for a in info["tasks"]]}))
            return info["tasks"] and info["tasks"][0]["state"] == "RUNNING"
        esperar(conectado, 90)
        real = requests.get(url + "/config", timeout=10).json()
        real["database.password"] = cfg["config"]["database.password"]
        (OUT / "connector.json").write_text(json.dumps(real, indent=2))
        run("docker", "exec", "flink-jobmanager", "flink", "run", "-d",
            "-py", "/opt/flink/g1_pipeline.py")
        esperar(running)
        def conferir(fase, quantidades):
            def pronto():
                df = ler(s3)
                if df is not None:
                    contagens = df.op.value_counts().to_dict()
                    print(contagens)
                    if all(contagens.get(k, 0) >= v for k, v in quantidades.items()):
                        return [df]
            validar(con, fase, esperar(pronto)[0])
        conferir("inicial", {"r": 1000})
        esperar(running)
        with con.transaction():
            con.execute(operacoes())
        conferir("final", {"r": 1000, "u": 100, "c": 50, "d": 30})
        esperar(running)
        (OUT / "flink.json").write_text(json.dumps(requests.get(FLINK).json(), indent=2))
        (OUT / "objetos.txt").write_text("\n".join(o["Key"] for pagina in
            s3.get_paginator("list_objects_v2").paginate(Bucket="datalake") for o in pagina["Contents"]))
        from capturas import capturar
        capturar()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        subprocess.run(["docker", "ps", "--format", "{{.Names}} {{.Status}}"])
        for nome in ("flink-taskmanager", "flink-jobmanager", "kafka-connect"):
            log = subprocess.run(["docker", "logs", "--tail", "200", nome],
                                 capture_output=True, text=True, errors="replace")
            for linha in (log.stdout + log.stderr).splitlines():
                if any(k in linha for k in ("Exception", "Error", "ERROR", "Caused by")):
                    for k in ("CDC_PASSWORD", "ALARIK_ACCESS_KEY", "ALARIK_SECRET_KEY", "PGPASSWORD"):
                        if os.getenv(k):
                            linha = linha.replace(os.environ[k], "***")
                    print(linha[:300])
        raise

