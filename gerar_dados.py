from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from faker import Faker


def cliente(fake):
    hoje = datetime.now().replace(microsecond=0)
    cadastro = fake.date_between(start_date="-4y", end_date="-1d")
    qtd = fake.random_int(0, 20)
    compra = fake.date_time_between(start_date=datetime.combine(cadastro, datetime.min.time()),
                                    end_date=hoje) if qtd else None
    total = Decimal(fake.random_int(100, 50000) * qtd) / 100
    nome = fake.name().replace("'", "''")
    data = f"'{compra}'" if compra else "NULL"
    return f"('{nome}', '{cadastro}', {data}, {total:.2f}, {qtd})"


def carga():
    fake = Faker("pt_BR")
    fake.seed_instance(2026)
    sql = ("INSERT INTO public.clientes_lake "
           "(nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra) VALUES\n"
           + ",\n".join(cliente(fake) for _ in range(1000)) + ";\n")
    Path("sql/00_carga.sql").write_text(sql, encoding="utf8")
    return sql


if __name__ == "__main__":
    carga()
