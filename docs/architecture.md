# Arquitetura — Crypto Analytics Lakehouse

## Visão geral

Plataforma de dados moderna em arquitetura **Medallion** sobre Databricks +
Delta Lake + Unity Catalog, consumindo a API pública do CoinGecko.

```
                ┌──────────────────────┐
                │   CoinGecko API      │
                │  /coins/markets      │
                └──────────┬───────────┘
                           │ HTTP (retry + backoff)
                           ▼
┌──────────────────────────────────────────────────────────────┐
│                    UNITY CATALOG: crypto_lakehouse             │
│                                                                │
│  ┌────────────┐     ┌────────────┐     ┌────────────────────┐ │
│  │  BRONZE    │ --> │  SILVER    │ --> │       GOLD         │ │
│  │ raw append │     │ clean +    │     │ dim_coin           │ │
│  │ only       │     │ dedup +    │     │ fact_market_daily  │ │
│  │ partition  │     │ MERGE      │     │ top_movers_daily   │ │
│  │ by date    │     │ + DQ gate  │     │ market_overview    │ │
│  └────────────┘     └────────────┘     └─────────┬──────────┘ │
└──────────────────────────────────────────────────┼───────────┘
                                                    ▼
                                          ┌──────────────────┐
                                          │     Power BI      │
                                          │   (DirectQuery /  │
                                          │     Import)       │
                                          └──────────────────┘
```

## Camadas

| Camada | Tabela | Estratégia de escrita | Propósito |
|--------|--------|-----------------------|-----------|
| Bronze | `bronze.coins_markets_raw` | **append-only**, particionado por `snapshot_date` | Histórico imutável do payload cru + metadados de auditoria (`run_id`, `ingestion_timestamp`, `source`) |
| Silver | `silver.coins_markets` | **MERGE** (upsert) por `(coin_id, snapshot_date)` | Dados limpos, tipados, deduplicados e validados |
| Gold | `gold.*` | **overwrite** (full refresh) | Modelo dimensional e agregações prontas p/ BI |

## Decisões de design

- **Lógica no pacote `src/`, não nos notebooks.** Notebooks são apenas
  *entrypoints*. Isso permite testes unitários, lint e versionamento limpo.
- **Funções de transformação puras** (`DataFrame -> DataFrame`): testáveis sem
  cluster e fáceis de raciocinar.
- **Schemas explícitos** (sem `inferSchema`): contrato de dados estável; o
  pipeline falha rápido se a API mudar.
- **Idempotência na silver** via `MERGE`: reprocessar um dia não duplica dados.
- **Gate de qualidade** entre silver e gold: schema/null/duplicate checks que
  abortam o job em falha crítica (`fail_fast`).
- **Logs estruturados em JSON** com `run_id` para rastreabilidade ponta a ponta.
- **Infra como código** com Databricks Asset Bundles (dev/prod).

## Métricas derivadas (Gold)

- `intraday_range_pct` — amplitude `(high-low)/low` em %, proxy de volatilidade diária.
- `volume_to_marketcap` — liquidez relativa (volume / market cap).
- `distance_from_ath_pct` — distância do topo histórico.
- `top_movers_daily` — maiores altas/baixas ranqueadas por dia.
- `market_overview_daily` — cap total, volume total, variação média/mediana.
