# CDC de clientes • PostgreSQL → Alarik

**Trabalho individual de Eduardo Buzin Sebben** · Ciência da Computação, ATITUS

A tabela `public.clientes_lake` registra o relacionamento de um cliente com a loja. O Debezium faz o snapshot inicial e lê o WAL pelo slot `slot_clientes`. O Kafka Connect publica JSON sem schema no tópico `sarandi.public.clientes_lake`. O PyFlink consome o tópico e o script Python no host reconstrói a tabela.

## Reprodução

Em **Actions → Laboratório CDC → Run workflow**, selecione main. O runner Ubuntu é descartável. O job prepara o Docker, roda os testes, cria a carga, valida o snapshot, aplica as operações, valida novamente e registra os arquivos em [outputs](outputs/). Verifique o status do job e as imagens antes de considerar a execução concluída.

Para reproduzir em uma VM Ubuntu limpa com Docker Compose v2, Git, sudo e Python 3.11, execute na raiz:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m playwright install --with-deps chromium
python -m unittest -v
python -u executar.py
```

O executor usa os repositórios [principal](https://github.com/fahadkalil/bigdata_docker) e [data lake](https://github.com/fahadkalil/bigdata_datalake_docker). Primeiro cria a rede bigdata_docker_default com os sete serviços indicados e depois inicia o Alarik. O host precisa resolver kafka como 127.0.0.1 para o consumidor auxiliar. O executor acrescenta essa entrada se ausente. Use uma VM dedicada, sem volumes anteriores. Não exponha os serviços na internet.

## Configuração e dados

- O Compose recebe ALARIK_ACCESS_KEY e ALARIK_SECRET_KEY pelo ambiente do Alarik e dos dois serviços Flink. O executor gera valores aleatórios quando ausentes, cria o bucket datalake via S3 e instala boto3 nos dois containers. Para execução manual, crie o bucket e gere as chaves no console, exporte as variáveis no host e repasse ao Flink. Não versionar credenciais.
- O banco bigdata atende em 127.0.0.1:5434. O executor usa a senha do serviço postgres. O arquivo 01_tabela.sql define o esquema e 02_replicacao.sql cria o usuário e a publicação. O executor atribui uma senha temporária, resolvida no Connect por EnvVarConfigProvider. O conector é registrado pela API REST em localhost:8083 e pode ser inspecionado no [Kafbat](http://localhost:8085).
- gerar_dados.py grava sql/00_carga.sql com 1.000 nomes fictícios pt_BR. As datas de compra respeitam o cadastro. Sem compras, a data fica nula e o gasto é zero. O número 00 identifica a carga, aplicada após a criação da tabela.
- [Flink](http://localhost:8081) usa janelas de processamento de 30 s. A chave é a data de ts_ms em America/Sao_Paulo. O job converte dias e microssegundos desde a época, conserva centavos com Decimal e extrai o id de before nos deletes. Cada janela não vazia grava Parquet Snappy no [Alarik](http://localhost:3000) em bronze/cdc/clientes_lake/dt=AAAA-MM-DD/eventos-epoch_ms.parquet. Endpoint interno http://alarik:8080.
- silver_clientes.py usa http://localhost:9000, pagina a listagem e concatena os arquivos. Ordena por LSN, usa instante e tipo como desempate e descarta exclusões após selecionar a última versão por id. Eventos repetidos podem aparecer na bronze após reinício. A silver substitui o arquivo do dia em silver/clientes_lake/dt=AAAA-MM-DD/clientes.parquet. Para repetir só a validação, exporte PGPASSWORD e as chaves S3 da instância em uso e execute `python silver_clientes.py`.

## Critérios de conferência

| Momento | Eventos acumulados esperados | Clientes esperados |
|---|---|---:|
| Snapshot | 1.000 r | 1.000 |
| Após gerar_operacoes.py e sql/03_operacoes.sql | mais 50 c, 100 u e 30 d | 1.020 |

O id 1 recebe três compras e o id 2 é atualizado e excluído. Cada execução compara COUNT(*) e SUM(total_gasto) do PostgreSQL com o Parquet relido e confere as seis colunas de todos os registros. Os valores acima são expectativas. Os relatórios validacao_inicial.txt e validacao_final.txt contêm as medições reais quando gerados. Confira também connector.json, o estado RUNNING e as capturas de cada operação e partição em outputs.
