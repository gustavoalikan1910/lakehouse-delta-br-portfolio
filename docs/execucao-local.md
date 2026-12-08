# Instale e rode sua primeira consulta

Você vai carregar duas cotações fictícias da PTAX, preparar os dados e consultá-los no Trino. A PTAX é uma taxa de câmbio de referência do Banco Central. O exercício usa uma amostra incluída no projeto e roda no seu computador.

## 1. Prepare o computador

- **Instale o Git** para baixar uma cópia do projeto. Feche e reabra o terminal depois da instalação. [Instalação do Git](https://git-scm.com/install/)
- **Instale o Docker.** No Windows e no macOS, instale e abra o Docker Desktop. No Linux, use o Docker Engine com o plugin Docker Compose. O Compose inicia os serviços do projeto em conjunto. [Instalação do Docker](https://docs.docker.com/get-started/get-docker/)
- **Separe recursos para a primeira execução.** Use Docker Compose 2.24.4 ou mais recente, contêineres Linux e pelo menos 8 GB de memória disponíveis para o Docker. Tenha espaço para os downloads e mantenha a internet ligada. A primeira execução pode levar vários minutos.

Abra o **PowerShell** no Windows ou o **Terminal** no macOS e no Linux. Nas instruções abaixo, copie um bloco por vez e pressione **Enter**. Quando aparecer uma versão para cada sistema, use a do seu.

```text
git --version
docker compose version
docker info
```

Os dois primeiros comandos mostram as versões instaladas. O último confirma a conexão com o serviço do Docker. Se ele informar que o serviço está indisponível, abra o Docker Desktop ou inicie o Docker Engine e tente de novo.

> A demonstração foi testada no Windows com Docker Desktop, contêineres Linux em x86-64 e Docker Compose 5.7.0. O guia inclui os comandos para macOS e Linux. Em máquinas ARM, o funcionamento depende de as imagens oferecerem suporte a essa arquitetura.

## 2. Baixe o projeto

No terminal, entre na pasta em que você costuma guardar seus projetos. Os comandos criam uma subpasta chamada `lakehouse` e entram nela. No Windows, use uma pasta principal com caminho curto para evitar problemas com nomes de arquivos longos.

```sh
git -c core.longpaths=true clone --config core.longpaths=true https://github.com/gustavoalikan1910/lakehouse-delta-br-portfolio.git lakehouse
cd lakehouse
```

Use esse mesmo terminal dentro da pasta `lakehouse` para todos os passos seguintes. Para conferir onde está, execute `Get-Location` no PowerShell ou `pwd` no macOS e no Linux.

## 3. Crie a configuração local

Crie uma cópia do arquivo de exemplo. O novo arquivo guarda a configuração usada apenas no seu computador.

**Windows, no PowerShell**

```powershell
Copy-Item .env.demo.example .env.demo
notepad .env.demo
```

**macOS e Linux, no Terminal**

```sh
cp .env.demo.example .env.demo
```

No macOS ou Linux, abra o arquivo `.env.demo` em um editor de texto. O ponto no começo do nome indica um arquivo oculto. Se preferir e tiver o editor instalado, execute `nano .env.demo` no terminal. No Windows, o comando anterior já abre o arquivo no Bloco de Notas.

Em `.env.demo`, encontre a linha `MINIO_ROOT_PASSWORD=` e escreva, depois do sinal de igual, uma senha nova com pelo menos 16 letras e números. Salve o arquivo com o nome `.env.demo`. As outras linhas já trazem os valores da demonstração.

Use este comando para conferir a configuração.

```sh
docker compose --env-file .env.demo config --quiet
```

Se estiver tudo certo, o comando volta ao terminal sem imprimir nada.

## 4. Inicie os serviços

O comando abaixo monta o ambiente local e espera os serviços ficarem prontos. Na primeira vez você verá mensagens de download e preparação.

```sh
docker compose --env-file .env.demo up -d --build --wait --wait-timeout 300 minio load-control-api trino
```

Quando voltar ao terminal, prepare o espaço onde o MinIO vai guardar os arquivos.

```sh
docker compose --env-file .env.demo run --rm --no-deps --build minio-init
```

Em seguida, cadastre a PTAX e diga ao Spark onde ler e gravar os dados.

```sh
docker compose --env-file .env.demo exec -T load-control-postgres psql -U load_control -d load_control -v ON_ERROR_STOP=1 -f /demo/ptax.sql
```

Na primeira vez, espere ver `INSERT 0 1`, `INSERT 0 2` e `COMMIT`. São um cadastro da PTAX e duas configurações, uma para cada tabela que você vai consultar. Se repetir o comando, `INSERT 0 0` indica que os cadastros já existem.

## 5. Carregue e organize as cotações

**Leia a amostra.** O Python abre o arquivo que acompanha o projeto e guarda uma cópia no MinIO.

```sh
docker compose --env-file .env.demo run --rm --no-deps --build python-runner python -m ingestion.sources.bcb.ptax --start-date 2026-08-27 --end-date 2026-08-28 --input-json /demo/ptax.json
```

Procure por `2 registros` e `Arquivo validado no MinIO` na saída.

**Monte as tabelas.** O Spark cria uma tabela para preservar os registros recebidos, chamada Raw, e outra para os dados preparados para consulta, chamada Silver. A primeira execução baixa bibliotecas adicionais. Aguarde o terminal liberar para o próximo comando.

```sh
docker compose --env-file .env.demo run --rm --build spark-ptax-pilot
```

**Disponibilize as tabelas para consulta.** Este comando registra no Trino onde estão as duas tabelas.

```sh
docker compose --env-file .env.demo run --rm --no-deps python-runner python -m ingestion.local_spark.load_control_trino_register
```

O resultado lista `lakehouse.raw_bcb.ptax` e `lakehouse.silver_bcb.ptax`.

## 6. Faça sua primeira consulta

Copie este comando inteiro. A parte entre aspas é a consulta em SQL que pede data, valor de compra e valor de venda.

```sh
docker compose --env-file .env.demo exec -T trino trino --user lakehouse_reader --output-format CSV --execute "SELECT datahoracotacao, cotacaocompra, cotacaovenda FROM lakehouse.silver_bcb.ptax ORDER BY datahoracotacao"
```

O terminal mostra as duas cotações fictícias abaixo.

```text
"2026-08-27 13:10:00.000","5.101","5.102"
"2026-08-28 13:10:00.000","5.201","5.202"
```

<details>
<summary>Exercício extra — Como saber se reexecutar duplica dados?</summary>

Rode o Spark de novo com o mesmo arquivo.

```sh
docker compose --env-file .env.demo run --rm spark-ptax-pilot
```

Depois conte as linhas de cada tabela.

```sh
docker compose --env-file .env.demo exec -T trino trino --user lakehouse_reader --output-format CSV --execute "SELECT (SELECT count(*) FROM lakehouse.raw_bcb.ptax) AS raw_rows, (SELECT count(*) FROM lakehouse.silver_bcb.ptax) AS silver_rows"
```

O resultado esperado é `"2","2"`. O Spark guardou até onde processou e retomou desse ponto.

</details>

<details>
<summary>Onde posso ver os arquivos no navegador?</summary>

Abra o [console local do MinIO](http://127.0.0.1:9001). Entre com o usuário `ptax_demo` e com a senha que você colocou em `.env.demo`. Abra o espaço de armazenamento `eng-dev` e procure o arquivo em `landing/bcb_ptax/`. As tabelas gravadas pelo Spark ficam em `delta/raw/bcb/ptax/` e `delta/silver/bcb/ptax/`.

</details>

## 7. Encerre a demonstração

Quando terminar, este comando para os serviços da demonstração e mantém os dados salvos. Para retomar, volte ao passo 4.

```sh
docker compose --env-file .env.demo down
```

## Se algo der errado

| O que apareceu | O que verificar |
| --- | --- |
| `git` ou `docker` não é reconhecido | Confira a instalação, feche o terminal e abra de novo. |
| O Docker não responde | Abra o Docker Desktop ou inicie o Docker Engine. Tente `docker info` antes de continuar. |
| O arquivo `.env.demo` não foi encontrado | Confira se você está na pasta `lakehouse` e se salvou o arquivo com esse nome. |
| A porta já está em uso | Confira se outro serviço usa as portas 8010, 8081, 9000 ou 9001. Para ver os contêineres ativos, use `docker ps`. Libere a porta antes de repetir o passo 4. |
| Apareceu “Trino server is still initializing” | O serviço de consultas ainda está terminando de iniciar. Aguarde alguns segundos e repita o comando. |
| A consulta diz que a tabela não existe | Confira se o Spark terminou e se o comando seguinte listou as tabelas Raw e Silver. Execute o passo que falhou antes de consultar de novo. |

## Depois da primeira consulta

Para testar com dados reais, rode o comando de leitura do passo 5 sem `--input-json /demo/ptax.json` e escolha datas de dias úteis diferentes da amostra. Em seguida, rode novamente o Spark e consulte a Silver. Se quiser agendar as etapas e acompanhar o estado de cada uma, siga a seção de Airflow abaixo.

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
