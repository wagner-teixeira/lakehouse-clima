# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Extração: API Open-Meteo → landing
# MAGIC
# MAGIC **API:** [Open-Meteo Historical Weather](https://open-meteo.com/en/docs/historical-weather-api),
# MAGIC sem chave, resposta em JSON. Dados de reanálise (ERA5), licença CC BY 4.0.
# MAGIC
# MAGIC **Fatia:** uma capital por chamada, o ano inteiro de uma vez (365 dias por resposta;
# MAGIC a API devolve um objeto `daily` com um array por variável).
# MAGIC
# MAGIC **Conferência antes de gravar:** a API não tem endpoint `/count`, então a contagem
# MAGIC esperada é o número de dias do ano pedido. O arquivo só é gravado se
# MAGIC `len(daily.time)` bater com esse número **e** se todos os arrays de variáveis tiverem
# MAGIC o mesmo tamanho. Se não bater, o notebook falha e nada é gravado.
# MAGIC
# MAGIC **Caminho na landing:**
# MAGIC `/Volumes/<catalogo>/bronze/landing/open_meteo/cidade=<cidade>/ano=<ano>/extraido_em=<UTC>.json`
# MAGIC
# MAGIC Cada extração gera um arquivo novo (o horário da extração está no nome). Assim a
# MAGIC Bronze guarda todas as versões, e a Silver decide qual vale (a mais recente).
# MAGIC Os bytes são gravados exatamente como a API respondeu.

# COMMAND ----------

dbutils.widgets.text("catalogo", "clima")
dbutils.widgets.text("ano", "2025")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

catalogo = dbutils.widgets.get("catalogo")
ano = int(dbutils.widgets.get("ano"))
extrair = dbutils.widgets.get("extrair")

# COMMAND ----------

if extrair != "sim":
    dbutils.notebook.exit("extrair = nao: extração pulada, a Bronze lê o que já está na landing")

# COMMAND ----------

import calendar
import json
import time
from datetime import datetime, timezone

import requests

URL = "https://archive-api.open-meteo.com/v1/archive"
VARIAVEIS = ["temperature_2m_max", "temperature_2m_min", "precipitation_sum", "wind_speed_10m_max"]

# As três capitais: climas bem diferentes (subtropical de altitude, equatorial, subtropical).
CIDADES = {
    "sao_paulo":    {"latitude": -23.55, "longitude": -46.63},
    "manaus":       {"latitude": -3.12,  "longitude": -60.02},
    "porto_alegre": {"latitude": -30.03, "longitude": -51.23},
}

LANDING = f"/Volumes/{catalogo}/bronze/landing/open_meteo"


def baixar(params, tentativas=5):
    """GET com espera crescente (1, 2, 4, 8, 16 s) para 429 e 5xx. Outro erro falha na hora."""
    for i in range(tentativas):
        r = requests.get(URL, params=params, timeout=60)
        if r.status_code == 200:
            return r
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(2 ** i)
            continue
        raise RuntimeError(f"HTTP {r.status_code}: {r.text[:300]}")
    raise RuntimeError(f"Desisti depois de {tentativas} tentativas: HTTP {r.status_code}")

# COMMAND ----------

dias_esperados = 366 if calendar.isleap(ano) else 365
extraido_em = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
conferencia = []

for cidade, coord in CIDADES.items():
    params = {
        **coord,
        "start_date": f"{ano}-01-01",
        "end_date": f"{ano}-12-31",
        "daily": ",".join(VARIAVEIS),
        "timezone": "America/Sao_Paulo",
    }
    resposta = baixar(params)
    dados = json.loads(resposta.content)

    recebidos = len(dados["daily"]["time"])
    tamanhos = {v: len(dados["daily"][v]) for v in VARIAVEIS}
    bate = recebidos == dias_esperados and all(t == recebidos for t in tamanhos.values())
    conferencia.append((cidade, dias_esperados, recebidos, bate))

    if not bate:
        raise ValueError(f"{cidade}: esperava {dias_esperados} dias, recebi {recebidos}; arrays {tamanhos}. Nada gravado.")

    pasta = f"{LANDING}/cidade={cidade}/ano={ano}"
    dbutils.fs.mkdirs(pasta)
    caminho = f"{pasta}/extraido_em={extraido_em}.json"
    with open(caminho, "wb") as f:
        f.write(resposta.content)  # os bytes como a API respondeu
    print(f"✓ {caminho}  ({len(resposta.content):,} bytes)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Conferência landing × API

# COMMAND ----------

display(spark.createDataFrame(conferencia, "cidade string, dias_esperados int, dias_recebidos int, bate boolean"))
