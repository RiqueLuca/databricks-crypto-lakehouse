# Power BI — Conexão e datasets

As tabelas **Gold** são o ponto de consumo. Conecte o Power BI direto ao
Databricks SQL Warehouse usando o conector nativo.

## 1. Conectar

`Obter Dados` → `Azure Databricks` (ou `Databricks`) → informe:

- **Server Hostname** e **HTTP Path** do seu *SQL Warehouse*
  (em Databricks: SQL Warehouses → o warehouse → *Connection details*).
- Autenticação: *Personal Access Token* ou *Microsoft Entra ID*.
- Catalog: `crypto_lakehouse` → Schema: `gold`.

Use **Import** para dashboards rápidos ou **DirectQuery** para dados sempre
atualizados (as tabelas gold já são pequenas e otimizadas com Z-ORDER).

## 2. Modelo de dados (star schema)

```
        dim_coin (coin_id)
              │ 1
              │
              │ *
   fact_market_daily (coin_id, snapshot_date)
```

- `dim_coin` → `fact_market_daily` por `coin_id` (1:N).
- `top_movers_daily` e `market_overview_daily` são tabelas analíticas
  autossuficientes (use como páginas dedicadas).
- Marque `snapshot_date` como **tabela de datas** (crie uma dimensão de
  calendário se quiser drill por mês/trimestre).

## 3. Tabelas disponíveis

| Tabela | Grão | Uso sugerido |
|--------|------|--------------|
| `gold.dim_coin` | 1 linha por moeda | Slicer / filtro de moeda |
| `gold.fact_market_daily` | moeda × dia | Séries de preço, market cap, volatilidade |
| `gold.top_movers_daily` | moeda × dia × tipo | Cartões de maiores altas/baixas |
| `gold.market_overview_daily` | dia | KPIs de mercado (cap total, volume, variação média) |

## 4. Medidas DAX sugeridas

```DAX
Market Cap (B USD) = DIVIDE(SUM(fact_market_daily[market_cap_usd]), 1e9)

Avg 24h Change % = AVERAGE(fact_market_daily[price_change_pct_24h])

BTC Dominance % =
VAR btc = CALCULATE(SUM(fact_market_daily[market_cap_usd]),
                    dim_coin[coin_id] = "bitcoin")
VAR total = SUM(fact_market_daily[market_cap_usd])
RETURN DIVIDE(btc, total) * 100
```

## 5. Sugestões de visuais

- **Linha**: preço do BTC/ETH ao longo do tempo (`snapshot_date`).
- **Cartões**: cap total de mercado, volume 24h, nº de moedas.
- **Tabela/Barras**: top 10 altas e baixas do dia (`top_movers_daily`).
- **Treemap**: market cap por moeda (`dim_coin` + `fact_market_daily`).
- **Dispersão**: `volume_to_marketcap` × `price_change_pct_24h` (liquidez vs. retorno).
