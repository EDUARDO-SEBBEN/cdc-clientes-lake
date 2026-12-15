# CDC de clientes com PostgreSQL, Kafka, PyFlink e Alarik

**Eduardo Buzin Sebben** · Ciência da Computação · ATITUS · Trabalho individual

A tabela `public.clientes_lake` contém id, nome completo, data de cadastro, última compra, total gasto e quantidade de compras. O Faker gera 1.000 clientes fictícios. A compra mais recente respeita a data de cadastro. Quem nunca comprou tem gasto zero e última compra nula.

## 1. Preparar o ambiente

Use Bash, Python 3.11, Docker Compose v2 e um ambiente da disciplina sem dados anteriores. Na raiz deste projeto, com os dois repositórios do professor em pastas vizinhas, execute os comandos na mesma sessão.

~~~bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
git clone https://github.com/fahadkalil/bigdata_docker.git ../bigdata_docker
git clone https://github.com/fahadkalil/bigdata_datalake_docker.git ../bigdata_datalake_docker
~~~

Se já tiver os clones, pule os dois comandos git. Inicie primeiro o ambiente principal para criar a rede bigdata_docker_default. Use uma senha exclusiva para a replicação.

~~~bash
read -rsp 'Senha de replicação: ' CDC_PASSWORD; echo
export CDC_PASSWORD
cat > ../bigdata_docker/cdc.override.yml <<'YAML'
services:
  kafka-connect:
    environment:
      - CDC_PASSWORD
      - CONNECT_CONFIG_PROVIDERS=env
      - CONNECT_CONFIG_PROVIDERS_ENV_CLASS=org.apache.kafka.common.config.provider.EnvVarConfigProvider
  flink-jobmanager:
    environment: [ALARIK_ACCESS_KEY, ALARIK_SECRET_KEY]
  flink-taskmanager:
    environment: [ALARIK_ACCESS_KEY, ALARIK_SECRET_KEY]
YAML
principal() {
  docker compose -f ../bigdata_docker/docker-compose.yml -f ../bigdata_docker/cdc.override.yml "$@"
}
principal up -d postgres pgweb kafka kafka-connect kafbat-ui
docker compose -f ../bigdata_datalake_docker/docker-compose.yml up -d
~~~

No [console Alarik](http://localhost:3000), crie o bucket **datalake** e gere um par de chaves com leitura e gravação. Informe as credenciais no terminal e mantenha os valores fora do Git.

~~~bash
read -rsp 'Access key: ' ALARIK_ACCESS_KEY; echo
read -rsp 'Secret key: ' ALARIK_SECRET_KEY; echo
read -rsp 'Senha do usuário admin do PostgreSQL: ' PGPASSWORD; echo
export ALARIK_ACCESS_KEY ALARIK_SECRET_KEY PGPASSWORD
principal up -d flink-jobmanager flink-taskmanager
for nome in flink-jobmanager flink-taskmanager; do
  docker exec -u 0 "$nome" python -m pip install 'boto3>=1.36,<2' tzdata
done
~~~

## 2. Criar a tabela, carregar os dados e ativar o CDC

Para reproduzir as evidências use a carga SQL incluída. Para gerar outra carga, rode `python gerar_dados.py` antes desta etapa. O gerador substitui o arquivo de carga.

~~~bash
banco() {
  principal exec -T postgres psql -v ON_ERROR_STOP=1 -U admin -d bigdata "$@"
}
banco < sql/01_tabela.sql
banco < sql/02_replicacao.sql
principal exec postgres psql -U admin -d bigdata -c '\password leitor_cdc'
banco < sql/00_carga.sql
~~~

No comando de senha, repita o valor de CDC_PASSWORD. No [Kafbat](http://localhost:8085), abra Kafka Connect, selecione o cluster debezium e crie o conector com [connector.json](debezium/connector.json). Se a tela separar os campos, use o valor de `name` para o nome e o conteúdo de `config` para as propriedades. Preserve a referência à variável de ambiente. Confirme o estado RUNNING e os eventos de snapshot (r) no tópico `sarandi.public.clientes_lake`.

## 3. Gravar a bronze e validar a silver

~~~bash
docker cp g1_pipeline.py flink-jobmanager:/opt/flink/g1_pipeline.py
docker exec flink-jobmanager flink run -d -py /opt/flink/g1_pipeline.py
~~~

Confira o job RUNNING no [Flink](http://localhost:8081). O PyFlink lê o tópico desde o início e agrupa os eventos em janelas de 30 segundos por data de ts_ms em America/Sao_Paulo. Usa after para r, c e u e o id de before para d. Converte dias e microssegundos desde a época Unix e preserva os centavos com Decimal. Grava Parquet Snappy em `bronze/cdc/clientes_lake/dt=AAAA-MM-DD/eventos-<epoch_ms>.parquet` via http://alarik:8080.

Aguarde a gravação da carga inicial no Alarik. Execute no host, conectado ao PostgreSQL em 127.0.0.1:5434 e ao Alarik em http://localhost:9000.

~~~bash
python silver_clientes.py && mv outputs/validacao_manual.txt outputs/validacao_inicial.txt
banco -c 'SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake;'
~~~

A silver pagina os objetos da bronze, ordena por LSN, mantém a última versão de cada id e descarta os excluídos. Grava as seis colunas em `silver/clientes_lake/dt=AAAA-MM-DD/clientes.parquet` com Snappy, usando a data da execução. Uma segunda execução no mesmo dia atualiza o mesmo objeto.

## 4. Aplicar as operações e conferir os resultados

Mantenha o job em RUNNING. O arquivo gerado por `python gerar_operacoes.py` já está incluído. Aplique-o uma única vez. São 50 inserções, 100 atualizações e 30 exclusões. O id 1 recebe três compras e o id 2 é atualizado e depois excluído.

~~~bash
banco -1 -f - < sql/03_operacoes.sql
~~~

Após a próxima janela, confira se os novos arquivos chegaram à bronze. Repita a validação.

~~~bash
python silver_clientes.py && mv outputs/validacao_manual.txt outputs/validacao_final.txt
banco -c 'SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake;'
~~~

| Validação | Clientes no PostgreSQL e na silver | Total no PostgreSQL e na silver |
|---|---:|---:|
| [Inicial](outputs/validacao_inicial.txt) | 1.000 | R$ 2.499.865,10 |
| [Final](outputs/validacao_final.txt) | 1.020 | R$ 2.550.490,11 |

As [evidências](outputs/) mostram as mensagens do Kafbat, a configuração do conector, o job Flink, os objetos do Alarik e a comparação dos seis campos.
