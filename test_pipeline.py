import unittest
import json
from decimal import Decimal
from g1_pipeline import normalizar, CAMPOS


class TestCDC(unittest.TestCase):
    def test_conversao(self):
        e = dict(op="r", source={"lsn": 123}, ts_ms=1704070800000,
                 after=dict(id=1, nome_completo="Teste", dt_cadastro=1,
                            dt_ultima_compra=1000001, total_gasto="9.10", qtd_compra=1))
        r = normalizar(json.dumps(e))
        self.assertEqual(r["dt"], "2023-12-31")
        self.assertEqual(str(r["dt_cadastro"]), "1970-01-02")
        self.assertEqual(str(r["dt_ultima_compra"]), "1970-01-01 00:00:01.000001")
        self.assertEqual(r["total_gasto"], Decimal("9.10"))

    def test_delete(self):
        e = dict(op="d", before={"id": 2}, after=None, source={"lsn": 5}, ts_ms=0)
        self.assertEqual(normalizar(json.dumps(e))["id"], 2)

    def test_ordem(self):
        import pandas as pd
        from silver_clientes import reconstruir
        rows = [dict.fromkeys(CAMPOS) | dict(id=i, lsn=l, op=o, ts_ms=1, qtd_compra=l)
                for i, l, o in [(2, 6, "d"), (1, 4, "u"), (1, 2, "u"), (2, 3, "u"),
                                (1, 1, "r"), (1, 4, "u")]]
        atual = reconstruir(pd.DataFrame(rows))
        self.assertEqual(atual.columns.tolist(), CAMPOS)
        self.assertEqual(atual.qtd_compra.tolist(), [4])
