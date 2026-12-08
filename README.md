# Lakehouse Delta BR

Plataforma de engenharia de dados que transforma respostas de fontes públicas em tabelas consultáveis por SQL. O projeto começou com a PTAX, a taxa de referência de câmbio do Banco Central do Brasil, e evoluiu para incorporar catálogos da Tabela FIPE e rankings de emplacamentos do Autoo.

**[Rode a demonstração da PTAX](docs/execucao-local.md)** · [Entenda a arquitetura](docs/arquitetura-spark-local.md) · [Suba a orquestração com Airflow](docs/execucao-local.md#orquestração-com-airflow) · [Explore a estratégia FIPE](docs/estrategia-fipe-incremental.md)

## Como funciona

```mermaid
flowchart LR
    A["BCB, FIPE e Autoo"] --> B["Python: extrair e validar"]
    B --> C["Landing: arquivos locais"]
    B --> D["MinIO: cópia dos arquivos originais"]
    C --> E["Spark: processar arquivos novos"]
    E --> F["MinIO + Delta Lake: Raw"]
    F --> G["MinIO + Delta Lake: Silver"]
    G --> H["Trino: consulta SQL"]
    H <--> I["Hive Metastore: catálogo"]
    J["Airflow"] -. agenda .-> B
    J -. dispara .-> E
    J -. aciona o registro .-> H
    K["Controle de Cargas: cadastro de tabelas e regras"] -. parametriza .-> E
```

- **Coleta com rastreabilidade.** Cada fonte tem um módulo Python. A coleta valida a resposta, grava o arquivo na landing e publica uma cópia no MinIO com metadados, como o identificador da fonte e o checksum SHA-256.
- **Processamento incremental.** O Spark usa checkpoints, registros do progresso de cada carga. A Raw preserva o conteúdo da origem e anexa metadados de ingestão. A Silver remove duplicatas pela chave de negócio e atualiza ou insere registros com `MERGE`. As duas camadas usam o formato Delta Lake.
- **Regras declaradas por tabela.** O Controle de Cargas é uma API com PostgreSQL que registra quais tabelas estão ativas, seus formatos, caminhos e chaves. O banco `load_control` usa `objects` para cadastrar os dados e `instances` para configurar as camadas Raw e Silver. O mesmo executor Spark usa esse cadastro para processar fontes diferentes.
- **Orquestração e consumo.** O Airflow agenda as coletas e o processamento. Após o Spark concluir, um fluxo registra as tabelas no catálogo consultado pelo Trino. A separação permite investigar cada etapa de forma independente.

## Demonstração

O [guia local](docs/execucao-local.md) usa Docker Compose e dois registros fictícios no formato da API do Banco Central. A execução percorre os módulos reais de coleta, publicação no MinIO, processamento Spark, registro e consulta. O resultado esperado é **duas linhas na Raw e duas na Silver**, inclusive após repetir o processamento sem arquivos novos. A primeira execução precisa de internet para baixar as imagens e as dependências.

```sql
SELECT datahoracotacao, cotacaocompra, cotacaovenda
FROM lakehouse.silver_bcb.ptax
ORDER BY datahoracotacao;
```

### Execução pelo Airflow

Em uma validação com Docker Desktop no Windows, o Airflow coletou cinco cotações reais da API pública do Banco Central, executou o Spark e acionou o registro no Trino. A consulta retornou cinco linhas na Raw e cinco na Silver. O [guia de orquestração](docs/execucao-local.md#orquestração-com-airflow) descreve como repetir o fluxo.

## Escopo

| Fonte | Implementação |
| --- | --- |
| Banco Central | Coleta de cotações PTAX e fluxo completo até a Silver consultada pelo Trino. |
| Tabela FIPE | Coleta incremental de referências, marcas, modelos, anos e preços, com retomada por cursor. O agendamento atual avança a busca de anos de carros sob limite de chamadas. |
| Autoo | Coleta e publicação dos rankings de emplacamentos na landing. |

O projeto cobre a ingestão até a Silver e o acesso por SQL. A camada Gold, voltada a indicadores e aplicações consumidoras, faz parte da evolução planejada.

## Código e testes

| Local | Conteúdo |
| --- | --- |
| [airflow/dags](airflow/dags) | Fluxos agendados, chamados de DAGs no Airflow. |
| [src/ingestion](src/ingestion) | Coleta Python, publicação no MinIO e processamento Spark. |
| [src/load_control_api](src/load_control_api) | API do cadastro de tabelas e regras. |
| [docker](docker) | Imagens, configuração do catálogo e migrações. |
| [demo](demo) e [tests](tests) | Amostra de PTAX, cadastro de demonstração e testes automatizados. |

Os [comandos de teste](docs/execucao-local.md#testes) cobrem o código Python e as transformações FIPE com dados de exemplo.
