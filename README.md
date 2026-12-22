# Spark Fundamentals

Material gratuito do curso **Spark Fundamentals**, de Douglas Littig (DL Treinamentos): 13 boards em PDF e 5 labs em notebooks Databricks, no Spark 4.

## Por onde começar

Siga a tabela na ordem. Em cada módulo, leia os boards e depois rode o lab.

| Módulo | Boards | Lab |
|---|---|---|
| 1 · O que é o Spark | [1.1 O que é o Spark](boards/aula-1.1-o-que-e-o-spark.pdf) · [1.2 Componentes](boards/aula-1.2-componentes-do-spark.pdf) · [1.3 Arquitetura de execução](boards/aula-1.3-arquitetura-de-execucao.pdf) · [1.4 Por baixo do capô](boards/aula-1.4-por-baixo-do-capo.pdf) | [Lab 1: A arquitetura na Spark UI](notebooks/lab-1-explorando-a-arquitetura-com-a-spark-ui.py) |
| 2 · A API na prática | [2.1 DataFrame, schema e I/O](boards/aula-2.1-dataframe-e-sql.pdf) · [2.2 Catalyst: SQL = DataFrame](boards/aula-2.2-catalyst-e-a-prova-sql-dataframe.pdf) | [Lab 2: DataFrame × SQL](notebooks/lab-2-dataframe-vs-sql.py) |
| 3 · ETL na prática | [3.1 Nulos e colunas](boards/aula-3.1-valores-nulos-e-colunas.pdf) · [3.2 Built-in, UDF e Pandas UDF](boards/aula-3.2-funcoes-built-in-e-udf.pdf) | [Lab 3: ETL, limpeza e enriquecimento](notebooks/lab-3-etl-limpeza-e-enriquecimento.py) |
| 4 · Sistemas distribuídos | 4.1 Shared nothing (em breve) · [4.2 Partições](boards/aula-4.2-particoes-e-sizing.pdf) · [4.3 Shuffle](boards/aula-4.3-shuffle.pdf) · [4.4 MapReduce](boards/aula-4.4-mapreduce.pdf) | [Lab 4: Partições e shuffle](notebooks/lab-4-particoes-e-shuffle-na-pratica.py) |
| 5 · Fechamento | [5.1 O curso numa cadeia só](boards/aula-5.1-fechamento.pdf) | — |
| 6 · Extra: Delta Lake | [6.1 Delta Lake](boards/aula-6.1-bonus-delta-lake.pdf) | [Lab 6: Delta Lake na prática](notebooks/lab-6-delta-lake-na-pratica.py) |

## Como usar

1. No workspace Databricks, crie uma **Git folder** apontando para este repositório. Se preferir, use **Workspace → Import → URL** com o link de cada notebook.
2. Rode no compute descrito no início de cada notebook: Databricks Runtime **17.3 LTS**, compute clássico all-purpose, access mode **Dedicated**, pelo menos **1 worker**, Unity Catalog, **Photon desligado**. O cluster precisa de saída para a internet.
3. Rode os labs em ordem. Os Labs 2 e 3 leem o arquivo que o Lab 1 extrai; o Lab 4 lê a tabela que o Lab 3 grava; o Lab 6 usa os dois.

## Dataset

Histórico diário do **BTC/USD** na corretora Bitstamp: abertura, máxima, mínima, fechamento e volume de cada dia. Nenhum arquivo de dados fica neste repositório. O setup do Lab 1 chama a [API pública da Bitstamp](https://www.bitstamp.net/api/) (sem chave, sem cadastro) e grava a resposta num Volume do Unity Catalog, em `/Volumes/<catálogo>/spark_fundamentals/dados/btcusd/`.

A extração é incremental:

| Quando | O que ela traz | Arquivo gravado |
|---|---|---|
| Lab 1, primeira execução | O histórico, de 18/08/2011 a 30/09/2026 (5.523 dias) | `btcusd_2011-08-18_2026-09-30.json` |
| Lab 1, execuções seguintes | Nada: a pasta já tem esses dias | nenhum |
| Lab 6, a cada execução | Do dia seguinte ao último já gravado até ontem (D-1, em UTC). Se a pasta já está em dia, nada | `btcusd_<primeiro dia>_<último dia>.json` |

Os Labs 1 a 4 usam só o arquivo do histórico, que é um período fechado. Por isso as suas contagens batem com as descritas nos notebooks, em qualquer dia que você rodar. O Lab 6 faz a carga diária e acrescenta os dias novos na tabela Delta.

O dia corrente nunca entra: ele ainda não fechou, e o preço mudaria a cada chamada.

Cada arquivo é JSON Lines, um dia por linha. Todos os campos chegam como texto, do jeito que a API manda:

```json
{"timestamp": "1313625600", "open": "10.90", "high": "10.90", "low": "10.90", "close": "10.90", "volume": "0.48990826"}
```

`timestamp` é o dia em segundos desde 01/01/1970 (meia-noite UTC). `volume` é a quantidade de bitcoins negociados no dia.

## Créditos

- Conceitos conferidos na documentação oficial do [Apache Spark](https://spark.apache.org/docs/4.0.0/) e do [Databricks](https://docs.databricks.com/).
- Este projeto não é afiliado à Databricks nem à Apache Software Foundation.
