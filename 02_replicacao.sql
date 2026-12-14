CREATE ROLE leitor_cdc WITH LOGIN REPLICATION;
GRANT CONNECT ON DATABASE bigdata TO leitor_cdc;
GRANT USAGE ON SCHEMA public TO leitor_cdc;
GRANT SELECT ON public.clientes_lake TO leitor_cdc;
CREATE PUBLICATION pub_clientes FOR TABLE public.clientes_lake;
-- A senha temporária é definida pelo executor, fora do arquivo.
