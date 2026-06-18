# Rascunho de post para LinkedIn

> Copie, ajuste o tom e adicione 2–3 prints (diagrama da arquitetura, o job
> rodando no Databricks e um dashboard do Power BI).

---

🚀 Acabei de finalizar meu novo projeto de portfólio: **Crypto Analytics Lakehouse**

Um pipeline de dados **end-to-end** que ingere preços de criptomoedas da API do
CoinGecko e entrega datasets prontos para análise — construído com as mesmas
práticas que eu usaria em produção. 👇

🏗️ **Arquitetura Medallion (Bronze → Silver → Gold)** em Delta Lake
🗂️ **Unity Catalog** com catalog, schemas e managed tables governadas
🔁 **Idempotência** com MERGE/upsert — reprocessar um dia não duplica dados
✅ **Gate de qualidade de dados**: schema, null e duplicate checks que abortam o
job em falha crítica
🧪 **Testes unitários** com pytest nas transformações Spark e no cliente da API
📜 **Logs estruturados em JSON** com run_id para rastreabilidade ponta a ponta
🚀 **Infra como código** com Databricks Asset Bundles (ambientes dev/prod)
🤖 **CI/CD** no GitHub Actions (lint + testes a cada push)
📊 **Camada Gold em star schema** conectada ao **Power BI**

O que eu mais curti foi tratar o projeto como software de verdade: a lógica vive
em um pacote Python testável, e os notebooks são só os entrypoints de
orquestração. Isso deixa tudo versionável, testável e fácil de evoluir.

Métricas analíticas geradas: volatilidade intradiária, liquidez relativa
(volume/market cap), distância do topo histórico, top movers diários e KPIs
gerais de mercado.

🛠️ Stack: Apache Spark · Delta Lake · Databricks · Unity Catalog ·
Databricks Asset Bundles · Python · pytest · GitHub Actions · Power BI

🔗 Código aberto no GitHub: https://github.com/RiqueLuca/databricks-crypto-lakehouse

#DataEngineering #Databricks #ApacheSpark #DeltaLake #Lakehouse #Python
#PowerBI #DataQuality #Medallion #ETL

---

## Ideias de diferenciais para evoluir depois (e gerar novos posts)

- 🔮 **Camada de previsão**: modelo simples (Prophet/ARIMA) prevendo preço e
  publicando em `gold.forecast_daily`.
- 🌊 **Streaming**: trocar o batch diário por **Delta Live Tables** ou
  **Structured Streaming** com Auto Loader.
- 🧮 **Feature store** para um modelo de classificação de tendência.
- 🔔 **Alertas**: Databricks SQL Alerts quando uma moeda varia > X% no dia.
- 🧊 **Time travel demo**: comparar o snapshot de hoje vs. 30 dias atrás com
  `VERSION AS OF`.
- 📈 **Great Expectations / DLT expectations** no lugar do DQ caseiro.
- 🏷️ **Lineage e tags** no Unity Catalog para governança.
