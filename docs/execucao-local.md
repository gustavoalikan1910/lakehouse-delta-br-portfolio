# Execute a plataforma localmente

## Demonstração PTAX

Use Git e Docker Compose v2.24.4 ou mais recente com contêineres Linux. No macOS e Windows, use Docker Desktop. No Linux, use Docker Engine com o plugin Compose. Reserve pelo menos 8 GB de memória para o Docker e espaço para as imagens e as dependências baixadas no primeiro build. Máquinas Intel, AMD e ARM dependem da disponibilidade de todas as imagens para a arquitetura usada.

No Windows, clone em um caminho curto, como `C:\src\deltalake`, com `git -c core.longpaths=true clone <endereço-do-repositório> C:\src\deltalake`. Os testes da FIPE usam arquivos com partições aninhadas.

A demonstração foi validada no Windows com Docker Desktop, contêineres Linux em x86-64 e Docker Compose 5.7.0.

### 1. Configure o ambiente

Use os comandos a partir da raiz do repositório. Em Bash, rode `cp .env.demo.example .env.demo`. No PowerShell, rode `Copy-Item .env.demo.example .env.demo`.

Abra `.env.demo` e preencha `MINIO_ROOT_PASSWORD` com uma senha aleatória de pelo menos 16 caracteres alfanuméricos. Esse arquivo fica fora do Git. A demonstração usa a mesma senha descartável para os bancos internos e para o MinIO. As portas são vinculadas a `127.0.0.1` e o projeto Compose tem nome próprio, `ptax-demo`. Execute em uma máquina com as portas 8010, 8081, 9000 e 9001 livres.

### 2. Suba os serviços e cadastre a tabela

```sh
docker compose --env-file .env.demo config --quiet
docker compose --env-file .env.demo up -d --build --wait --wait-timeout 300 minio load-control-api trino
docker compose --env-file .env.demo run --rm --no-deps --build minio-init
docker compose --env-file .env.demo exec -T load-control-postgres psql -U load_control -d load_control -v ON_ERROR_STOP=1 -f /demo/ptax.sql
```

O primeiro build compila o [MinIO Community](https://github.com/minio/minio/releases/tag/RELEASE.2025-10-15T17-29-55Z) a partir de uma revisão fixa do código-fonte. O Spark também baixa bibliotecas Java na primeira execução. `minio-init` é uma tarefa de inicialização e termina com código zero. A documentação da API do cadastro fica em `http://127.0.0.1:8010/docs`. Consulte os objetos em `/api/objects` e as instâncias em `/api/objects/{object_id}/instances`. O console do MinIO fica em `http://127.0.0.1:9001`.

O banco `load_control` inicializa em um volume próprio. Em uma instalação existente, atualize a configuração com as variáveis `LOAD_CONTROL_*` do arquivo de exemplo. Exporte os cadastros a reaproveitar e importe-os no novo banco antes de ativar as cargas.

### 3. Extraia, processe e registre

```sh
docker compose --env-file .env.demo run --rm --no-deps --build python-runner python -m ingestion.sources.bcb.ptax --start-date 2026-08-27 --end-date 2026-08-28 --input-json /demo/ptax.json
docker compose --env-file .env.demo run --rm --build spark-ptax-pilot
docker compose --env-file .env.demo run --rm --no-deps python-runner python -m ingestion.local_spark.load_control_trino_register
```

A amostra contém duas cotações **fictícias**. A coleta grava a entrada na landing e a copia para `eng-dev/landing/bcb_ptax/` no MinIO. O executor Spark usa a mesma configuração e o mesmo código de processamento usados pelo Airflow. O registro deve listar `lakehouse.raw_bcb.ptax` e `lakehouse.silver_bcb.ptax`.

Para usar a API do Banco Central, retire `--input-json /demo/ptax.json` e escolha um intervalo de dias úteis diferente da amostra. Cada intervalo produz um arquivo com nome próprio. O checkpoint do Spark acompanha arquivos já processados.

### 4. Consulte e repita

```sh
docker compose --env-file .env.demo exec -T trino trino --user lakehouse_reader --output-format CSV --execute "SELECT datahoracotacao, cotacaocompra, cotacaovenda FROM lakehouse.silver_bcb.ptax ORDER BY datahoracotacao"
docker compose --env-file .env.demo exec -T trino trino --user lakehouse_reader --output-format CSV --execute "SELECT (SELECT count(*) FROM lakehouse.raw_bcb.ptax) AS raw_rows, (SELECT count(*) FROM lakehouse.silver_bcb.ptax) AS silver_rows"
```

Com a amostra, a primeira consulta exibe as linhas de 27 e 28 de agosto de 2026, e a segunda retorna `"2","2"`. Repita o Spark sem alterar a entrada e consulte as contagens novamente para verificar o checkpoint. Para encerrar e preservar os dados, rode `docker compose --env-file .env.demo down`.

## Orquestração com Airflow

Esta configuração usa contêineres Linux com acesso ao socket `/var/run/docker.sock`. Ela funciona com Docker Engine local em Linux e foi exercitada no Windows com Docker Desktop. Use outro clone ou encerre a demonstração primeiro para liberar as portas. O agendador usa o socket para criar os contêineres de execução. Mantenha a interface, o MinIO, a API do cadastro e o Trino no endereço de loopback. Os usuários do Trino nesta configuração são nomes usados pelas regras de acesso em um ambiente local, sem autenticação de rede.

1. Copie `.env.example` para `.env`. Preencha senhas e chaves independentes. Use valores alfanuméricos nas senhas dos bancos. Para a chave Fernet, uma chave de criptografia do Airflow, você pode gerar 32 bytes aleatórios com o Python: `python3 -c 'import base64, secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())'`.
2. Crie `data/landing` e `data/soccerdata`. Configure `AIRFLOW_LANDING_HOST_PATH` com o caminho que o Docker Engine enxerga e `AIRFLOW_SOCCERDATA_CACHE_HOST_PATH` com o caminho absoluto do cache.
   - **Linux:** use `id -u` e `id -g` para configurar o executor Python, com permissão de escrita na landing. A conta Spark (UID 1001) precisa ler os arquivos e atravessar os diretórios. Obtenha `DOCKER_GID` com `stat -c '%g' /var/run/docker.sock`.
   - **Windows com Docker Desktop:** para um clone em `C:\src\deltalake`, o caminho da landing usado no teste segue o formato `/run/desktop/mnt/host/c/src/deltalake/data/landing`. Ajuste o caminho ao seu clone. Use `DOCKER_GID=0` se o socket estiver no grupo `root`, como no ambiente testado. Rode os comandos com `docker compose` no PowerShell.
3. Mantenha `AIRFLOW_DAGS_PAUSED_AT_CREATION=true` na instalação nova. Isso permite ativar apenas os fluxos que já têm dados de entrada e configuração.

```sh
docker compose -f docker-compose.yml -f docker-compose.spark.yml config --quiet
docker compose -f docker-compose.yml -f docker-compose.spark.yml build python-runner spark-ptax-pilot
docker compose up -d --build --wait --wait-timeout 300 minio load-control-api trino airflow-api-server airflow-scheduler airflow-dag-processor
docker compose run --rm --build minio-init
docker compose exec -T load-control-postgres psql -U load_control -d load_control -v ON_ERROR_STOP=1 < demo/ptax.sql
```

No PowerShell, faça a carga do cadastro com `Get-Content -Raw demo/ptax.sql | docker compose exec -T load-control-postgres psql -U load_control -d load_control -v ON_ERROR_STOP=1`.

Abra `http://127.0.0.1:8080` com o usuário e a senha configurados no arquivo `.env`. Consulte `http://127.0.0.1:8080/api/v2/monitor/health` para verificar o banco, o agendador e o processador de fluxos.

Ative `eng_prd_landing_bcb_ptax` e aguarde a coleta ou dispare uma execução manual. Ao ativar uma DAG com agenda, o Airflow também pode enfileirar a última execução agendada. Confirme o sucesso da coleta antes de ativar e executar o Spark. Para uma amostra previsível no lugar da coleta agendada, rode o comando abaixo. Ele usa o mesmo módulo Python e a landing compartilhada com o Airflow.

```sh
docker compose run --rm -v "$PWD/demo/ptax.json:/demo/ptax.json:ro" python-runner python -m ingestion.sources.bcb.ptax --start-date 2026-08-27 --end-date 2026-08-28 --input-json /demo/ptax.json
```

Ative `eng_prd_trino_register` e, depois, `eng_prd_spark_autoloader`. O Spark aciona o registro no Trino ao concluir. Na validação pelo Airflow, cada execução Spark iniciou um contêiner novo e baixou suas bibliotecas Java. Confirme os estados no Airflow e consulte a Silver com os comandos da demonstração, trocando `docker compose --env-file .env.demo` por `docker compose`. A coleta real consulta a API pública do Banco Central. Para a FIPE, configure o token do provedor e cadastre as tabelas quando houver landing válida. Para Autoo, construa a imagem com `docker build -f docker/autoo/Dockerfile -t deltalake-eng-dados-autoo:pilot .` e revise as condições de acesso à fonte antes de agendar.

## Testes

No Bash:

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -v
PYTHONPATH=src python3 tests/test_fipe_model_years_cursor.py
```

No PowerShell:

```powershell
$env:PYTHONPATH = 'src'
python -m unittest discover -s tests -v
python tests/test_fipe_model_years_cursor.py
```

Para testar as transformações Spark da FIPE com arquivos de exemplo, use a configuração da demonstração. O teste roda sem consultar a API da FIPE e sem publicar tabelas.

```sh
docker compose --env-file .env.demo run --rm --no-deps --build spark-ptax-pilot fipe_transform_fixture_check.py
```
