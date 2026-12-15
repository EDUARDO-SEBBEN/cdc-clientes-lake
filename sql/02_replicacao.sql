CREATE ROLE leitor_cdc WITH LOGIN REPLICATION;
GRANT CONNECT ON DATABASE bigdata TO leitor_cdc;
GRANT USAGE ON SCHEMA public TO leitor_cdc;
GRANT SELECT ON public.clientes_lake TO leitor_cdc;
CREATE PUBLICATION pub_clientes FOR TABLE public.clientes_lake;
-- No psql, use \password leitor_cdc e informe o mesmo valor de CDC_PASSWORD.
