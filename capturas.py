"""Evidências visuais das interfaces reais do laboratório."""
import os
import re
from pathlib import Path
from playwright.sync_api import sync_playwright
from g1_pipeline import TOPICO

OUT = Path("outputs")


def capturar():
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        p = browser.new_page(viewport={"width": 1750, "height": 1040})
        p.set_default_timeout(9000)

        def foto(nome):
            p.wait_for_timeout(1500)
            p.screenshot(path=OUT / (nome + ".png"), full_page=True)

        def abrir(texto):
            p.get_by_text(texto, exact=True).first.click()

        def flink():
            p.goto("http://localhost:8081")
            p.get_by_text(re.compile("Clientes Lake")).first.click()
            p.get_by_text("RUNNING", exact=True).first.wait_for()
            foto("flink_running")

        def kafbat():
            from confluent_kafka import Consumer, TopicPartition
            c = Consumer({"bootstrap.servers": "localhost:9092", "group.id": "evidencias",
                          "enable.auto.commit": False})
            partes = c.list_topics(TOPICO, timeout=15).topics[TOPICO].partitions
            c.assign([TopicPartition(TOPICO, n, 0) for n in partes])
            import json
            exemplos = {}
            for _ in range(1200):
                m = c.poll(5)
                if m is None:
                    break
                if not m.error():
                    exemplos.setdefault(json.loads(m.value())["op"], (m.partition(), m.offset()))
                if len(exemplos) == 4:
                    break
            c.close()
            for op, (part, offset) in exemplos.items():
                url = ("http://localhost:8085/ui/clusters/bigdata-kafka-cluster/all-topics/"
                       f"{TOPICO}/messages?keySerde=String&valueSerde=String&limit=100"
                       f"&seekDirection=FORWARD&seekType=OFFSET&seekTo={part}-{offset}"
                       f"&partitions={part}")
                p.goto(url)
                p.wait_for_timeout(2500)
                linha = p.locator("tbody tr").filter(has_text="before").first
                if linha.count():
                    linha.click()
                foto("kafbat_" + op)

        def alarik():
            p.goto("http://localhost:3000")
            p.locator("input:visible").first.fill(os.environ.get("ADMIN_USERNAME", "alarik"))
            senha = p.locator('input[type=password]')
            senha.fill(os.environ["ADMIN_PASSWORD"])
            senha.press("Enter")
            p.wait_for_timeout(3000)
            if p.locator("input[type=password]").count():
                raise RuntimeError("Verifique login")
            if not p.get_by_text("datalake", exact=True).count():
                p.get_by_text(re.compile("Buckets", re.I)).first.click()
            abrir("datalake")
            raiz = p.url
            for camada in ("bronze", "silver"):
                if camada == "silver":
                    p.goto(raiz)
                for pasta in ([camada, "cdc", "clientes_lake"] if camada == "bronze"
                              else [camada, "clientes_lake"]):
                    p.get_by_text(re.compile("^" + pasta + "/?$")).first.dblclick()
                foto("alarik_" + camada + "_particao")
                p.get_by_text(re.compile("^dt=")).first.dblclick()
                p.get_by_text(re.compile("parquet")).first.wait_for()
                foto("alarik_" + camada + "_objetos")

        falhas = []
        for func in (flink, kafbat, alarik):
            try:
                func()
            except Exception as exc:
                print(func.__name__, type(exc).__name__, str(exc)[:200])
                falhas.append(func.__name__)
                if not p.locator("input[type=password]").count():
                    foto("diagnostico_" + func.__name__)
        browser.close()
        if falhas:
            raise RuntimeError(falhas)
