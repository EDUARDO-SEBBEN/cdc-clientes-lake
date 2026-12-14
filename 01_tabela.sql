CREATE TABLE public.clientes_lake (
    id SERIAL PRIMARY KEY,
    nome_completo VARCHAR(255),
    dt_cadastro DATE,
    dt_ultima_compra TIMESTAMP,
    total_gasto NUMERIC(15,2),
    qtd_compra INT,
    CHECK (dt_ultima_compra::date >= dt_cadastro),
    CHECK (qtd_compra >= 0 AND total_gasto >= 0),
    CHECK (qtd_compra <> 0 OR total_gasto = 0)
);
ALTER TABLE public.clientes_lake REPLICA IDENTITY FULL;
