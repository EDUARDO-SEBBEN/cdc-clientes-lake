from faker import Faker
from decimal import Decimal
from pathlib import Path
from gerar_dados import cliente


def operacoes():
    fake = Faker("pt_BR")
    fake.seed_instance(700)
    linhas = ["INSERT INTO public.clientes_lake "
              "(nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra) "
              f"VALUES {cliente(fake)};" for _ in range(50)]
    for i in [1, 1, 1, 2, *range(3, 99)]:
        valor = Decimal(fake.random_int(100, 30000)) / 100
        linhas.append("UPDATE public.clientes_lake SET qtd_compra = qtd_compra + 1, "
                      f"total_gasto = total_gasto + {valor:.2f}, "
                      "dt_ultima_compra = GREATEST(dt_ultima_compra, "
                      f"clock_timestamp() AT TIME ZONE 'America/Sao_Paulo') WHERE id = {i};")
    for i in [2, *range(200, 229)]:
        linhas.append(f"DELETE FROM public.clientes_lake WHERE id = {i};")
    sql = "\n".join(linhas) + "\n"
    Path("sql/03_operacoes.sql").write_text(sql, encoding="utf8")
    return sql


if __name__ == "__main__":
    operacoes()
