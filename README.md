# Lakehouse Delta BR

**Da cotação do dólar a uma tabela que você pode consultar.**

Este é um projeto de engenharia de dados para quem quer entender como uma informação sai de uma fonte, passa por um processo de organização e fica disponível para análise. A demonstração usa duas cotações fictícias no formato da **PTAX**, uma taxa de câmbio de referência publicada pelo Banco Central do Brasil.

Um lakehouse reúne o armazenamento de arquivos e a organização dos dados em tabelas. Neste projeto, você pode acompanhar esse caminho e consultar as duas cotações no seu computador. Também pode repetir o processamento e conferir o que mudou.

**[Instale e faça sua primeira consulta](docs/execucao-local.md)** · [Veja o fluxo](#como-funciona) · [Explore a arquitetura técnica](docs/arquitetura-spark-local.md)

## Como funciona

As setas contínuas mostram o caminho dos dados. As pontilhadas mostram quem agenda o trabalho ou fornece as regras.

```mermaid
flowchart TD
    accTitle: Da cotação à consulta
    accDescr: Python recebe a amostra, o Spark cria as tabelas Raw e Silver, o MinIO guarda os arquivos e o Trino permite consultar o resultado. Airflow e Controle de Cargas apoiam o processo.

    origem["Origem · Duas cotações de exemplo"] --> coleta["1. Receber os dados<br/>Python guarda uma cópia no MinIO"]
    coleta --> raw["2. Preservar os registros<br/>Spark grava a tabela Raw"]
    raw --> silver["3. Preparar os dados<br/>Spark organiza a tabela Silver"]
    silver --> consulta["4. Consultar<br/>Trino mostra as cotações"]

    agenda["Airflow<br/>Agenda e acompanha o trabalho"] -.-> coleta
    agenda -.-> raw
    regras["Controle de Cargas<br/>Informa o que o Spark deve fazer"] -.-> raw

    classDef input fill:#dbeafe,stroke:#2563eb,color:#172554
    classDef process fill:#ecfdf5,stroke:#059669,color:#022c22
    classDef output fill:#fef3c7,stroke:#b45309,color:#451a03
    classDef support fill:#f3e8ff,stroke:#9333ea,color:#3b0764
    class origem,coleta input
    class raw,silver process
    class consulta output
    class agenda,regras support
```

<details>
<summary>1. O que acontece quando o arquivo chega?</summary>

O Python lê o arquivo, confere se os campos de data, compra e venda estão presentes e guarda uma cópia no MinIO. O MinIO é o espaço de armazenamento de arquivos do projeto.

</details>

<details>
<summary>2. Para que serve a Raw?</summary>

A tabela **Raw** conserva os valores recebidos. Ela também registra de qual arquivo veio cada linha e quando entrou no sistema. Isso ajuda a conferir a origem dos dados se algo parecer errado.

</details>

<details>
<summary>3. O que muda na Silver?</summary>

A tabela **Silver** prepara os dados para consulta. Na PTAX, o Spark usa a data e a hora da cotação para identificar cada registro. Ele guarda o progresso do processamento. Se você rodar de novo com os mesmos arquivos, continuam existindo duas cotações.

</details>

<details>
<summary>4. Como vejo o resultado?</summary>

O **Trino** consulta as tabelas usando SQL, a linguagem usada para pedir informações a uma tabela. No guia você copia uma consulta pronta e vê as datas e os valores de compra e venda.

</details>

## Experimente na sua máquina

O primeiro exercício usa **Git**, para baixar o projeto, e **Docker**, para rodar os serviços. Você inicia cada etapa pelo terminal com uma amostra que já acompanha o código. Dá para fazer o exercício sem conta em um provedor de dados ou configuração do Airflow.

O guia mostra onde digitar os comandos, como criar a configuração local, o que esperar em cada etapa e como parar os serviços quando terminar. [Começar pelo guia de instalação](docs/execucao-local.md)

| Data da cotação fictícia | Compra | Venda |
| --- | ---: | ---: |
| 27/08/2026 | 5,101 | 5,102 |
| 28/08/2026 | 5,201 | 5,202 |

## O que você pode explorar depois

- **Receber dados de verdade.** A coleta da PTAX pode consultar a fonte pública do Banco Central. O projeto também tem uma coleta de catálogos da FIPE e outra de rankings de emplacamentos do Autoo. [Entenda a coleta da FIPE](docs/estrategia-fipe-incremental.md)
- **Automatizar o trabalho.** O Airflow permite agendar as etapas e acompanhar o resultado de cada uma. Em um teste no Windows, ele coletou cinco cotações do Banco Central, acionou o Spark e publicou as tabelas para consulta no Trino. [Guia do Airflow](docs/execucao-local.md#orquestração-com-airflow)
- **Ler o código.** Comece pelas [fontes de dados](src/ingestion/sources), veja os [fluxos do Airflow](airflow/dags) ou explore o [cadastro de cargas](src/load_control_api). A [arquitetura](docs/arquitetura-spark-local.md) explica como as partes se conectam.

O projeto já permite consultar os dados na Silver. A camada **Gold**, pensada para indicadores e painéis prontos para o uso, é uma próxima etapa.
