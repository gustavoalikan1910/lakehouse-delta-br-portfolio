# Estratégia incremental — Tabela FIPE

## Objetivo

Carregar a Tabela FIPE com rastreabilidade, retomada segura e baixo consumo de
requisições. A implementação inicial cobre somente `cars`; `motorcycles` e
`trucks` reutilizarão o mesmo desenho após a validação operacional.

## Entidades

O catálogo e os preços são carregados separadamente para respeitar a estrutura
da API e evitar repetir descobertas desnecessárias:

1. `references`: referências mensais disponíveis na FIPE.
2. `brands`: marcas por tipo de veículo e referência.
3. `models`: modelos por marca, tipo e referência.
4. `model_years`: anos/combustíveis por marca, modelo, tipo e referência.
5. `prices`: preço FIPE por combinação de marca, modelo e `year_id`.

O `year_id` incorpora ano e combustível, por exemplo `2020-5` para 2020 Flex.

## Regra de mutabilidade por referência

- A referência mais recente retornada por `/references` é **aberta**. Cada
  ciclo reconsulta `references`, `brands` e `models`, para descobrir novas
  marcas e modelos no mês vigente.
- O backfill de `model_years` usa um cursor persistente por `reference_code` e
  `vehicle_type`: cada lote consulta somente os modelos ainda pendentes, mesmo
  quando a `reference_date` muda.
- Uma referência deixa de ser aberta quando uma referência mais nova é
  publicada. Ela passa a **fechada** e não é consultada novamente.
- O último snapshot íntegro de uma referência fechada é preservado como o
  retrato definitivo daquele mês.

Uma varredura completa diária de `model_years` e `prices` não cabe na cota
atual de 1.000 chamadas/dia. Enquanto o backfill estiver em curso, a
reconciliação da referência aberta é progressiva; uma reconciliação integral
exige cota maior ou fonte em lote.

## Landing zone

As respostas da API são preservadas sem transformação. Para permitir que cada
entidade tenha sua camada Raw própria no Controle de Cargas, o nome da entidade é parte do
primeiro diretório, seguindo a convenção `landing/<fonte>_<entidade>` já usada
pela plataforma. `reference_date` identifica a data do snapshot extraído; o
mês FIPE é identificado por `reference_code` e preservado no manifesto.

Uma nova execução em outro dia cria um novo snapshot. Uma retentativa no mesmo
dia substitui apenas o arquivo daquele snapshot, mantendo a operação
idempotente. Não usamos `run_at` como partição, pois ele duplicaria o sentido
de `reference_date` e criaria uma convenção diferente da PTAX.

```text
data/landing/fipe_references/reference_date=2026-09-13/reference_code=9901/references.json
data/landing/fipe_brands/reference_date=2026-09-13/reference_code=9901/vehicle_type=cars/brands.json
data/landing/fipe_models/reference_date=2026-09-13/reference_code=9901/vehicle_type=cars/brand_code=901/models.json
data/landing/fipe_model_years/reference_date=2026-09-13/reference_code=9901/vehicle_type=cars/brand_code=901/model_code=9001/years.json
data/landing/fipe_prices/reference_date=2026-09-13/reference_code=9901/vehicle_type=cars/brand_code=901/model_code=9001/year_id=2020-5/price.json
data/landing/fipe_manifests/reference_date=2026-09-13/reference_code=9901/manifest.json
data/landing/fipe_progress/reference_code=9901/vehicle_type=cars/model_years.json
```

O manifesto registra o caminho relativo do objeto, endpoint, checksum, horário e
resultado de cada chamada. A entidade e as chaves de navegação são derivadas do
caminho; isso permite retomar somente itens pendentes no mesmo snapshot sem
alterar os JSONs originais.

O arquivo operacional `fipe_progress/.../model_years.json` é separado do
manifesto diário. Ele contém a lista dos pares `brand_code/model_code` já
concluídos para a referência aberta, é publicado também no MinIO e é
inicializado a partir de arquivos históricos de `fipe_model_years` quando não
existir. Assim, um lote do dia seguinte continua do próximo modelo pendente em
vez de voltar ao início. O mesmo caminho relativo é publicado no MinIO sob o
prefixo `landing/`, por exemplo:

```text
landing/fipe_prices/reference_date=2026-09-13/reference_code=9901/vehicle_type=cars/...
```
### Uso do limite da API

A documentação indica 500 requisições/dia sem autenticação e 1.000/dia com
token. Em 13/09/2026, um teste leve no endpoint `/references`, feito
separadamente sem token e com token, recebeu `200` nos dois casos. Ambos os
retornos anunciaram `x-ratelimit-limit: 1000` e
`x-ratelimit-remaining: 999`.

Esse resultado não demonstra uma cota somável de 1.500/dia: os headers podem
ser independentes, compartilhados ou apenas informativos. O pipeline continua
com orçamento seguro de 1.000 chamadas/dia autenticadas. Consultas anônimas
leves e reexecutáveis, como `references`, só serão usadas como otimização após
confirmarmos a política com o fornecedor ou observarmos o comportamento em
mais de um ciclo, sem colocar a carga em risco.

## Convenções da FipeAPI

A implementação deve respeitar as convenções publicadas em
<https://fipe.api.br/docs/comece-aqui>. Todas as chamadas usam `GET`, retornam
JSON e utilizam a base `https://fipe.parallelum.com.br/api/v2`. O token, quando
necessário, é enviado somente pelo backend no header
`X-Subscription-Token`; ele nunca entra em código, landing, logs ou Git.

### Escopo de veículos

A primeira carga usa somente `cars`. Os tipos `motorcycles` e `trucks` entram
posteriormente, reutilizando a mesma estrutura de entidades, caminhos e
chaves. O tipo do veículo é sempre parte da chave de negócio, mesmo quando a
execução inicial tiver apenas carros.

### `year_id` e combustível

`year_id` é um identificador textual composto por `ano-codigo_combustivel`, por
exemplo `2020-5` para modelo 2020 Flex. Ele deve ser preservado como string na
landing, Raw, manifestos e chaves; não pode ser convertido somente para ano.
Um modelo pode ter mais de um `year_id` para o mesmo ano, pois há combustíveis
diferentes. A convenção de combustível publicada é: `1` Gasolina, `2` Álcool,
`3` Diesel, `4` Elétrico, `5` Flex e `6` Híbrido.

O ano `32000` é válido e representa veículo zero km. Assim, por exemplo,
`32000-5` deve entrar na entidade `model_years` e na fila de `prices`; não é
um valor inválido nem deve ser descartado por validações de faixa de ano.

### Referências mensais

O endpoint `/references` é a fonte de verdade dos códigos de referência. A
consulta sem o parâmetro `reference` retorna o mês vigente; para consultar um
mês anterior, cada endpoint recebe `?reference=<codigo>`. Cada arquivo e cada
linha do manifesto registram `reference_code`, e a resposta de preço preserva
`referenceMonth` quando fornecida pela API.

A regra do lake permanece: a referência mais recente é aberta e é
reconciliada; referências anteriores, depois de fechadas, não são consultadas
novamente. `reference_date` é a data da extração do snapshot, não o mês de
referência FIPE.

### Respostas de erro e retomada

- `200`: gravar a resposta bruta e confirmar o item no manifesto.
- `401`: falha não retentável; interromper a execução e sinalizar token ausente,
  inválido ou expirado, sem registrar o segredo.
- `404`: registrar no manifesto como item inexistente para aquela combinação e
  referência; não repetir automaticamente na mesma execução.
- `429`: encerrar o lote de forma controlada, preservar os itens pendentes e
  retomar após a janela de limite; não insistir com retentativas rápidas.
- `500` e falhas transitórias de rede: aplicar retentativas exponenciais com
  limite; se esgotadas, marcar pendente para a próxima execução.

Essas regras se aplicam ao manifesto e ao orquestrador. A landing continua
fiel à resposta recebida e não contém mensagens de erro como se fossem dados.

## Camadas Silver planejadas

| Tabela | Chave de negócio |
| --- | --- |
| `silver_fipe.references` | `reference_code` |
| `silver_fipe.brands` | `reference_code, vehicle_type, brand_code` |
| `silver_fipe.models` | `reference_code, vehicle_type, brand_code, model_code` |
| `silver_fipe.model_years` | `reference_code, vehicle_type, brand_code, model_code, year_id` |
| `silver_fipe.prices` | `reference_code, vehicle_type, brand_code, model_code, year_id` |

No mês aberto, as tabelas Silver usam `MERGE` para atualizar chaves existentes
e inserir novas chaves. Referências fechadas não recebem novos `MERGE`s.

## Controle de Cargas

A FIPE usa cinco cadastros independentes no Controle de Cargas. Cadastre cada
entidade inicialmente inativa e ative-a após validar a landing, a transformação,
a escrita Delta e a consulta Trino.

| Objeto cadastrado | Raw: entrada / Delta / checkpoint / schema | Silver: Delta / checkpoint / schema | Chave Silver | Transformação Silver |
| --- | --- | --- | --- | --- |
| `fipe.references` | `landing/fipe_references` / `raw/fipe/references` / `checkpoints/raw/fipe/references` / `schema/raw/fipe/references` | `silver/fipe/references` / `checkpoints/silver/fipe/references` / `schema/silver/fipe/references` | `reference_code` | `fipe_reference` |
| `fipe.brands` | `landing/fipe_brands` / `raw/fipe/brands` / `checkpoints/raw/fipe/brands` / `schema/raw/fipe/brands` | `silver/fipe/brands` / `checkpoints/silver/fipe/brands` / `schema/silver/fipe/brands` | `reference_code, vehicle_type, brand_code` | `fipe_brand` |
| `fipe.models` | `landing/fipe_models` / `raw/fipe/models` / `checkpoints/raw/fipe/models` / `schema/raw/fipe/models` | `silver/fipe/models` / `checkpoints/silver/fipe/models` / `schema/silver/fipe/models` | `reference_code, vehicle_type, brand_code, model_code` | `fipe_model` |
| `fipe.model_years` | `landing/fipe_model_years` / `raw/fipe/model_years` / `checkpoints/raw/fipe/model_years` / `schema/raw/fipe/model_years` | `silver/fipe/model_years` / `checkpoints/silver/fipe/model_years` / `schema/silver/fipe/model_years` | `reference_code, vehicle_type, brand_code, model_code, year_id` | `fipe_model_year` |
| `fipe.prices` | `landing/fipe_prices` / `raw/fipe/prices` / `checkpoints/raw/fipe/prices` / `schema/raw/fipe/prices` | `silver/fipe/prices` / `checkpoints/silver/fipe/prices` / `schema/silver/fipe/prices` | `reference_code, vehicle_type, brand_code, model_code, year_id` | `fipe_price` |

Em cada tabela, a camada Raw usa `id_instance_type=1`,
`nm_instance_type=landing_to_raw` e `nm_source_format=json_as_is`; a camada Silver
usa `id_instance_type=2`, `nm_instance_type=raw_to_silver` e
`nm_source_format=delta`. Raw preserva a resposta JSON da API e apenas adiciona
metadados técnicos de ingestão. As transformações Silver extraem as chaves de
navegação do caminho do arquivo, normalizam os nomes da API e, em `prices`,
convertem `price` para decimal.

Os nomes de transformação acima são contratos a implementar e testar no
executor Spark antes da ativação; atualmente não se deve ativar um cadastro
com uma transformação ainda inexistente. Cada camada possui checkpoint e
schema próprios — nunca compartilhados entre entidades.

### Ordem de cadastro e ativação

1. Criar as cinco tabelas e suas camadas no Controle de Cargas com `fl_object_enabled=false` e `fl_instance_enabled=false`.
2. Implementar e testar os cinco transformadores Silver com exemplos JSON
   sintéticos e caminhos de landing representativos.
3. Produzir e validar a primeira landing de `references`, depois `brands`,
   `models`, `model_years` e `prices`; conferir schemas e checkpoints no MinIO.
4. Ativar no Controle de Cargas somente as entidades com landing, Raw e Silver validadas.
5. Executar `eng_prd_trino_register` após cada Silver validada para publicar
   `lakehouse.raw_fipe.<entidade>` e `lakehouse.silver_fipe.<entidade>`.
## Limite de requisições e execução em lotes

Com token limitado a 1.000 chamadas por dia, o executor reserva margem para
retentativas e processa, por padrão, até 800 chamadas por ciclo. Para
`model_years`, cerca de 109 chamadas são usadas no catálogo diário
(`references`, `brands` e `models`) e o restante avança o cursor persistente.

Uma revarredura integral diária do catálogo nacional, especialmente de preços,
exige plano ilimitado ou download mensal em CSV. Enquanto o limite diário
existir, a referência aberta é reconciliada progressivamente em lotes; a carga
histórica continua inalterada.

## Plano de execução controlada

Este plano valida um fluxo vertical mínimo antes de liberar o catálogo completo.
A execução inicial não usa a DAG agendada, não ativa entidades além das
explicitamente listadas e não consulta `models`, `model_years` ou `prices`.

### Preparação do teste

- Valide as cinco entidades no Spark com os [exemplos sintéticos](execucao-local.md#testes).
- Cadastre os objetos e as instâncias da FIPE inicialmente inativos.
- Mantenha a DAG agendada pausada durante o teste manual.

### Fase 1 — extração mínima real

Executar manualmente o extrator com `vehicle_type=cars` e
`max_requests=2`. As duas chamadas esperadas são `/references` e
`/cars/brands` da referência vigente. A tentativa seguinte, para modelos,
encerra o ciclo por orçamento antes de chamar a API.

Critérios de aceite:

1. Existem exatamente os arquivos de landing de `references` e `brands` para a
   `reference_date` do dia e o `reference_code` vigente.
2. Os mesmos objetos existem no MinIO, com checksum igual ao arquivo local.
3. O manifesto registra as duas chamadas como `success` e não expõe token.
4. Nenhum arquivo de `models`, `model_years` ou `prices` é produzido.

Se qualquer critério falhar, a execução para aqui; o Controle de Cargas permanece inativo e o
problema é corrigido antes de nova chamada à FIPE.

### Fase 2 — Raw e Silver de catálogo

Após a Fase 1 aprovada, ativar somente `fipe.references` e `fipe.brands` no
Controle de Cargas. Executar o Spark manualmente, uma tabela por vez, e confirmar:

1. Raw contém apenas os JSONs de sua entidade e os metadados técnicos de
   ingestão.
2. Silver contém as chaves documentadas, sem nulos, e não duplica linhas em
   uma segunda execução.
3. Checkpoints e schemas foram criados em paths exclusivos no MinIO.
4. `eng_prd_trino_register` publica as quatro tabelas:
   `raw_fipe.references`, `silver_fipe.references`, `raw_fipe.brands` e
   `silver_fipe.brands`.
5. Uma consulta Trino simples retorna os registros esperados.

A ativação é permanente somente depois desses critérios. Em caso de falha,
desativar as duas entidades, preservar landing e checkpoints para diagnóstico
e não apagar dados manualmente.

### Fase 3 — dimensões restantes

Repetir o mesmo ciclo para `models`, depois `model_years`, elevando o limite de
requisições somente quando a fase anterior estiver aceita. A ordem preserva a
hierarquia da API e permite retomada a partir do manifesto.

Para uma carga parcial, a entidade pode ser ativada após a validação técnica:
o checkpoint e a chave de negócio permitem que os lotes posteriores completem
a mesma referência sem duplicar a Silver. Isso não transforma uma carga
parcial em catálogo completo; a cobertura deve continuar explicitamente
registrada até a fila acabar.

### Fase 4 — preços em lote

Ativar `prices` somente depois das dimensões. Cada ciclo reserva margem para
retentativas e limita o total autenticado a 800 chamadas. Em `429`, o lote para
preservando pendências; a próxima execução retoma sem recriar chamadas já
confirmadas no manifesto. A referência vigente é reconciliada em novos
snapshots diários; referências fechadas permanecem imutáveis.

### Agendamento após a validação

A DAG `eng_prd_landing_fipe_veiculos` executa diariamente às 23:00 em
`America/Sao_Paulo`, limitada a `cars`, `model_years` e 800 chamadas. Ela
reconsulta o catálogo e avança o cursor persistente; não consulta `prices`.
O autoloader horário existente promove as entidades FIPE ativas e o registro
Trino ocorre após o Spark.
## Verificações reproduzíveis

A demonstração do repositório inicializa o cadastro apenas com a PTAX. Use os
[comandos de teste locais](execucao-local.md#testes) para verificar o cursor
da FIPE e as transformações Spark das cinco entidades com dados sintéticos.
Eles usam o formato da fonte e dispensam chamadas ao provedor.

## Ordem de implementação

1. Refatorar o extrator atual para persistir `references` e um manifesto.
2. Implementar `brands`, `models` e `model_years` para `cars` em lotes
   retomáveis.
3. Materializar a fila de `prices` e processá-la dentro do orçamento diário.
4. Registrar as cinco entidades no Controle de Cargas com Raw, Silver, checkpoint e schema
   próprios.
5. Validar a referência aberta com dados reais antes de habilitar motos e
   caminhões.
