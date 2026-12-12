# Lakehouse do clima: 3 capitais brasileiras em 2025

Pipeline em camadas (landing → Bronze → Silver → Gold) no **Databricks Free Edition**,
com Unity Catalog, Auto Loader, Delta Lake, `MERGE` por versão e um Job definido em
`databricks.yml` (Databricks Asset Bundles).

## A API

[Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api):
dados diários de reanálise climática (ERA5), **sem chave**, resposta em JSON, licença
CC BY 4.0. Nenhuma credencial existe neste repositório.

```
https://archive-api.open-meteo.com/v1/archive
  ?latitude=-23.55&longitude=-46.63
  &start_date=2025-01-01&end_date=2025-12-31
  &daily=temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max
  &timezone=America/Sao_Paulo
```

Cada resposta traz um objeto `daily` com um array por variável e um array `time` com os dias.

## A pergunta de negócio

**Como o clima de 2025 se comportou em três capitais de climas opostos (São Paulo,
Manaus e Porto Alegre): mês a mês, e nos dias extremos de calor e de chuva?**

## As camadas

```
API Open-Meteo ──01_extract──▶ landing (JSON cru) ──02_bronze──▶ bronze.open_meteo_<cidade>
     ──03_silver──▶ silver.clima_diario ──04_gold──▶ gold.clima_mensal
                                                     gold.extremos_por_cidade
```

| Camada | Objeto | Uma linha é |
|---|---|---|
| landing | `/Volumes/clima/bronze/landing/open_meteo/cidade=<c>/ano=2025/extraido_em=<UTC>.json` | um arquivo = uma resposta da API |
| Bronze | `clima.bronze.open_meteo_sao_paulo`, `_manaus`, `_porto_alegre` | uma resposta da API (365 dias em arrays) |
| Silver | `clima.silver.clima_diario` | um dia em uma capital |
| Gold | `clima.gold.clima_mensal` | um mês em uma capital |
| Gold | `clima.gold.extremos_por_cidade` | uma capital |

**Catálogo:** `clima`, com os schemas `bronze`, `silver` e `gold`, e os volumes
`bronze.landing` (arquivos da API) e `bronze.checkpoints` (memória do Auto Loader).

### Extração (`notebooks/01_extract`)
Fatia natural: **uma capital por chamada, o ano inteiro**. A API não tem endpoint de
contagem, então a conferência é pelo número de dias: o arquivo só é gravado se
`len(daily.time)` for igual aos dias do ano (365) e todos os arrays tiverem o mesmo
tamanho. 429 e 5xx são repetidos com espera crescente; outro erro falha na hora.
O horário da extração vai no nome do arquivo: cada extração é uma versão nova.

### Bronze parametrizada (`notebooks/02_bronze`)
Um notebook só. O widget `cidade` define a pasta lida na landing, a tabela e o
checkpoint. Auto Loader com `trigger(availableNow=True)`: rodar de novo sem arquivo
novo acrescenta 0 linhas. Colunas de auditoria: `_source_file`, `_ingested_at`,
`_extraido_em`, `_rescued_data`.

### Silver com contrato (`notebooks/03_silver`)
Schema explícito com comentário em todas as colunas, `posexplode` dos arrays diários,
tipos convertidos (`DATE`, `DOUBLE`, `TIMESTAMP`).

### Gold (`notebooks/04_gold`)
Duas tabelas `CREATE OR REPLACE`, com comentário na tabela e nas colunas, e uma
conferência de somas contra a Silver que **derruba o Job** se não bater.

## As decisões

| Decisão | Escolha | Por quê |
|---|---|---|
| **Grão** da Silver | um dia em uma capital | é a menor unidade que a API entrega (`daily`) |
| **Chave** | `(cidade, data)` | estável: o mesmo dia da mesma capital é a mesma linha em qualquer extração |
| **Versão** | `extraido_em`, o horário da extração | a reanálise ERA5 revisa os dias recentes; a extração mais nova é a melhor informação |
| **Condição do MERGE** | atualiza só se `extraido_em` for mais novo **e** algum valor mudou | re-extrair o mesmo dado não reescreve nada; o segundo MERGE toca 0 linhas |
| **Escopo** | 3 capitais, 2025 inteiro, **nenhuma linha removida** | um dia com medida nula continua sendo um dia; ele recebe um flag e a Gold decide |
| **Fatia** | cidade | cada chamada devolve uma capital inteira; uma task de Bronze por cidade, em paralelo |
| **Uma task de Silver só** | as 3 Bronzes entram num único MERGE | dois MERGEs na mesma tabela ao mesmo tempo dariam `ConcurrentAppendException` |

### Qualidade na Silver

| # | Regra | Linhas que violam | O que acontece |
|---|---|---|---|
| R1 | `temp_max_c >= temp_min_c` (máxima menor que mínima é impossível) | 0 | **falha o Job** |
| R2 | cada capital tem os 365 dias do ano | 0 | **falha o Job** |
| R3 | nenhuma das 4 medidas é nula | 0 | **flag** `medida_nula` em `dq_flags`, a linha fica |
| R4 | temperatura entre -10 e 45 °C, chuva entre 0 e 500 mm, vento entre 0 e 200 km/h | 0 | **flag** `fora_da_faixa` em `dq_flags`, a linha fica |

As quatro regras deram **0 violações** neste dado: a reanálise ERA5 é completa e
consistente para 2025. As regras continuam no notebook porque protegem as próximas
cargas (outro ano, outra cidade, uma resposta truncada), e a contagem de cada uma é
exibida a cada execução.

## Conferências de cada camada

Números da execução do Job com as 7 tasks verdes (a segunda execução, em 11/12/2026):

| Conferência | Resultado |
|---|---|
| landing × API | 365 dias recebidos de 365 esperados em cada capital (`bate = true` nas 3) |
| Bronze × landing | uma linha por arquivo; com duas extrações, 6 linhas e 2.190 dias em `daily` |
| Silver × Bronze | 2.190 dias explodidos, 1.095 versões antigas descartadas pela janela, **1.095 linhas** na Silver (365 por capital, de 01/01 a 31/12, 0 com flag) |
| Gold × Silver | `sum(dias)` = 1.095 nas duas tabelas; chuva total, dias com chuva e dias ≥ 35 °C batem (o notebook falha se não baterem) |

### Idempotência

| Execução | MERGE | Linhas afetadas |
|---|---|---|
| 1ª execução do Job | primeiro MERGE | 1.095 inseridas (tabela vazia) |
| 1ª execução do Job | segundo MERGE, mesma origem | **0** |
| 2ª execução do Job, com **nova extração** (versão mais nova, mesmos valores) | primeiro MERGE | **0** inseridas, **0** atualizadas |
| 2ª execução do Job | segundo MERGE | **0** |

A segunda execução prova as duas metades da condição de versão: a versão é mais nova,
mas como nenhum valor mudou, nada é reescrito.

### Execução do Job com as 7 tasks verdes

![Job pipeline_clima com as 7 tasks concluídas](docs/job_run.png)

## Como rodar

Precisa do [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) 0.218 ou mais novo.

```
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile lakehouse
databricks bundle validate -p lakehouse
databricks bundle deploy -p lakehouse
databricks bundle run pipeline_clima -p lakehouse
```

O Job `pipeline_clima` tem 7 tasks:
`setup` → `extract` → `bronze_sao_paulo` / `bronze_manaus` / `bronze_porto_alegre`
(em paralelo) → `silver` → `gold`.

Parâmetros do Job: `catalogo` (padrão `clima`), `ano` (`2025`) e `extrair`
(`sim`; com `nao`, a Bronze lê só o que já está na landing).
Se o Free Edition não permitir criar o catálogo, rode com `--params catalogo=workspace`.

## Onde travei

- **Rede do Free Edition:** o acesso de saída à internet é restrito a domínios confiáveis.
  Antes de escolher a API, testei Open-Meteo, Banco Central e Câmara num notebook
  (as três responderam 200).
- **Aspas no comentário da Gold:** a primeira execução falhou na task `gold` com
  `Syntax error at or near 'dia'`: um comentário de coluna tinha aspas simples
  (`'dia chuvoso'`) dentro do `ALTER COLUMN ... COMMENT '...'`. Corrigido escapando as
  aspas; as 6 tasks anteriores já tinham passado e o `max_concurrent_runs: 1` garantiu
  que a reexecução não colidisse.
- **Deploy pelo painel do workspace:** o painel de bundles ficou carregando por vários
  minutos. Fiz o deploy pelo Databricks CLI, como nas aulas.
