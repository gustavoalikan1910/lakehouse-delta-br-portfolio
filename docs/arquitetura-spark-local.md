# Arquitetura Spark e Delta Lake

O projeto executa em um único host de contêineres Linux. O Airflow orquestra os fluxos e o Spark processa os dados em modo local, com dois núcleos de execução. O MinIO guarda os arquivos de origem, as tabelas Delta Lake e o estado do processamento. O Trino lê as tabelas e usa o Hive Metastore como catálogo. A [demonstração PTAX](execucao-local.md) reproduz o caminho dos dados em um ambiente isolado.

## Fluxo e agendamento

Os fluxos do Airflow são definidos como grafos acíclicos direcionados (DAGs). Os horários usam `America/Sao_Paulo`.

| Fluxo | Responsabilidade | Agenda |
| --- | --- | --- |
| `eng_prd_landing_bcb_ptax` | Extrai as cotações e publica o arquivo. | Diariamente às 06h. |
| `eng_prd_landing_fipe_veiculos` | Reconsulta o catálogo FIPE e avança a carga histórica de anos para carros, com limite configurado de requisições. | Diariamente às 23h. |
| `eng_prd_landing_autoo_emplacamentos` | Publica os rankings mensais de emplacamentos. | Diariamente às 06h. |
| `eng_prd_spark_autoloader` | Executa o Spark para as tabelas ativas do cadastro. | A cada hora, de 03h30 a 23h30. |
| `eng_prd_trino_register` | Registra as tabelas Delta Raw e Silver no catálogo. | Após o sucesso do Spark. |

Cada coleta grava um arquivo na landing local, área temporária de entrada, e publica uma cópia no MinIO. O Controle de Cargas registra as tabelas ativas, formatos, caminhos, chaves de negócio e regras de transformação. O executor Spark consulta a API do Controle de Cargas e processa as tabelas ativas em sequência no mesmo contêiner.

## Processamento e recuperação

| Etapa | Comportamento |
| --- | --- |
| Landing → Raw | O Spark Structured Streaming processa os arquivos disponíveis em micro-lotes com `availableNow`. A Raw preserva os campos da fonte e adiciona o caminho do arquivo e o horário de ingestão. |
| Raw → Silver | O executor aplica a transformação cadastrada, deduplica cada lote pela chave de negócio e faz `MERGE` na tabela Delta. A PTAX usa `identity`, que preserva as colunas de origem e retira os metadados técnicos da Raw. |
| Silver e Raw → Catálogo | O executor consulta o Trino e registra as tabelas Delta ainda ausentes. As consultas usam `lakehouse.<camada>_<fonte>.<tabela>`. |

Cada camada mantém seu próprio checkpoint e esquema no MinIO. O checkpoint registra a posição do processamento e permite retomar a partir do último lote confirmado. O executor preserva colunas já conhecidas, aceita novas colunas compatíveis e rejeita mudanças incompatíveis de tipo.

Use nomes distintos para arquivos novos. Regravar um arquivo já confirmado no mesmo caminho não força sua releitura pelo Spark. Um reprocessamento integral exige uma decisão explícita, pois remove o estado e recria as tabelas Delta da tabela selecionada.

## PTAX

A coleta prepara um JSON com as cotações em `data[]`, campos `cotacaoCompra`, `cotacaoVenda` e `dataHoraCotacao`. A chave de negócio da Silver é `dataHoraCotacao`. Os caminhos são relativos ao bucket.

| Uso | Caminho |
| --- | --- |
| Entrada | `landing/bcb_ptax/` |
| Tabelas Delta | `delta/raw/bcb/ptax` e `delta/silver/bcb/ptax` |
| Checkpoints | `checkpoints/bcb/ptax/landing_to_raw` e `checkpoints/bcb/ptax/raw_to_silver` |
| Esquemas persistidos | `schemas/bcb/ptax/raw` e `schemas/bcb/ptax/silver` |

Para verificar a atualização dos dados, compare a última cotação disponível com a data esperada para a fonte e consulte o histórico de transações Delta.

```sql
SELECT count(*) AS total_registros,
       max(datahoracotacao) AS ultima_cotacao
FROM lakehouse.silver_bcb.ptax;

SELECT version, timestamp, operation
FROM lakehouse.silver_bcb."ptax$history"
ORDER BY version DESC;
```

## Novas fontes

1. Crie um módulo Python que valide a resposta, grave um arquivo na landing e publique uma cópia no MinIO.
2. Crie um fluxo `eng_prd_landing_<fonte>_<entidade>` com a orquestração da extração.
3. Cadastre a tabela e as camadas Raw e Silver no Controle de Cargas. Defina caminhos exclusivos para a entrada, tabelas, checkpoints e esquemas. A Silver exige uma chave de negócio.
4. Valide o primeiro arquivo e a transformação Silver antes de ativar o cadastro. Use o registro no Trino e uma consulta SQL para verificar o resultado.

A [estratégia FIPE](estrategia-fipe-incremental.md) detalha um caso com cinco entidades relacionadas e limite de chamadas. O escopo atual chega até a Silver. A estrutura de Gold e as aplicações consumidoras dependem dos indicadores que vierem a ser definidos.
