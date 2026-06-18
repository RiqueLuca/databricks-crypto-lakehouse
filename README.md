# 🪙 Crypto Analytics Lakehouse

> Plataforma de dados moderna em **arquitetura Medallion** que ingere preços de
> criptomoedas da **API CoinGecko**, processa em **Databricks + Delta Lake +
> Unity Catalog** e entrega datasets prontos para dashboards no **Power BI**.

[![CI](https://github.com/RiqueLuca/databricks-crypto-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/RiqueLuca/databricks-crypto-lakehouse/actions)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8?logo=delta&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)

---

## 🎯 O que este projeto demonstra

Um pipeline de dados **end-to-end, testado e pronto para produção** — não só um
notebook solto. As práticas em destaque:

- 🏗️ **Arquitetura Medallion** (Bronze → Silver → Gold) com Delta Lake.
- 🗂️ **Unity Catalog**: catalog, schemas e managed tables governadas.
- 🔁 **Idempotência** via `MERGE`/upsert na silver — reprocessar não duplica.
- ✅ **Gate de qualidade de dados**: schema, null e duplicate checks que abortam
  o job em falha crítica.
- 🧪 **Testes unitários** (pytest) das transformações e do cliente da API.
- 📜 **Logs estruturados em JSON** com `run_id` para rastreabilidade ponta a ponta.
- 🚀 **Infra como código** com **Databricks Asset Bundles** (dev/prod).
- 🤖 **CI/CD** no GitHub Actions (lint + testes + validação do bundle).
- 📊 **Datasets Gold** modelados em *star schema* prontos para Power BI.

## 🧱 Arquitetura

```
CoinGecko API ──▶ Bronze (raw, append-only) ──▶ Silver (clean, MERGE + DQ) ──▶ Gold (star schema) ──▶ Power BI
```

Detalhes e diagrama completo em [`docs/architecture.md`](docs/architecture.md).

| Camada | Tabela | Escrita | Conteúdo |
|--------|--------|---------|----------|
| 🥉 Bronze | `bronze.coins_markets_raw` | append-only, particionada por dia | payload cru + auditoria |
| 🥈 Silver | `silver.coins_markets` | MERGE (upsert) | limpo, tipado, deduplicado, validado |
| 🥇 Gold | `gold.dim_coin`, `gold.fact_market_daily`, `gold.top_movers_daily`, `gold.market_overview_daily` | overwrite | modelo dimensional p/ BI |

## 📁 Estrutura do projeto

```
databricks-crypto-lakehouse/
├── config/config.yaml              # parâmetros centralizados (sem hardcode)
├── src/
│   ├── ingestion/coingecko_client.py   # cliente HTTP (retry + backoff)
│   ├── bronze/bronze_ingest.py         # ingestão append-only
│   ├── silver/silver_transform.py      # limpeza + dedup + MERGE
│   ├── gold/gold_aggregations.py       # dimensões + fatos + agregações
│   ├── quality/data_quality.py         # framework de DQ (schema/null/dup)
│   └── utils/                          # config, logger JSON, schemas, spark
├── notebooks/                       # entrypoints Databricks (00→04)
├── tests/                           # pytest (cliente, silver, gold, qualidade)
├── resources/crypto_lakehouse_job.yml  # job DAB (Bronze→Silver→Gold, agendado)
├── databricks.yml                   # Databricks Asset Bundle (dev/prod)
├── powerbi/README.md                # conexão + modelo + medidas DAX
├── docs/architecture.md            # arquitetura e decisões de design
└── .github/workflows/ci.yml        # CI: lint + testes + validação do bundle
```

## 🚀 Como executar

### No Databricks (recomendado)

1. Conecte o repositório via **Git Folders** (Repos).
2. Rode `notebooks/00_setup_unity_catalog` uma vez (cria catalog/schemas/volume).
3. Implante o pipeline agendado com a CLI:
   ```bash
   databricks bundle validate
   databricks bundle deploy -t dev
   databricks bundle run crypto_lakehouse_daily -t dev
   ```
   O job executa Bronze → Silver → Gold em sequência, diariamente às 06:00 (BRT).

### Localmente (testes)

```powershell
python -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
pytest --cov=src
ruff check src tests
```

> ⚠️ Os testes que usam Spark exigem **Python ≤ 3.11 + Java 17** (compatível com
> PySpark 3.5). Os testes do cliente da API e dos utilitários rodam em Python puro.

## 📡 Fonte de dados

`GET https://api.coingecko.com/api/v3/coins/markets`
`?vs_currency=usd&order=market_cap_desc&per_page=100&page=1&sparkline=false`

Campos coletados: `id, symbol, name, current_price, market_cap, market_cap_rank,
total_volume, high_24h, low_24h, price_change_percentage_24h, circulating_supply,
total_supply, ath, ath_change_percentage, last_updated`.

## 📊 Métricas analíticas (Gold)

- **`intraday_range_pct`** — volatilidade diária `(high-low)/low`.
- **`volume_to_marketcap`** — liquidez relativa.
- **`distance_from_ath_pct`** — distância do topo histórico.
- **`top_movers_daily`** — maiores altas/baixas por dia.
- **`market_overview_daily`** — cap total, volume, variação média/mediana.

## 🛠️ Stack

`Apache Spark` · `Delta Lake` · `Databricks` · `Unity Catalog` ·
`Databricks Asset Bundles` · `Python` · `pytest` · `GitHub Actions` · `Power BI`

---

📌 Projeto de portfólio por **Henrique Luca** · dados do [CoinGecko](https://www.coingecko.com).
