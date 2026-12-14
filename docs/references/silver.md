# Références Silver

- [Soumission d’applications Spark 3.5.1](https://archive.apache.org/dist/spark/docs/3.5.1/submitting-applications.html) — mode client et génération du driver.
- [Conversions tolérantes dans Spark SQL 3.5.1](https://archive.apache.org/dist/spark/docs/3.5.1/sql-ref-ansi-compliance.html) et [try_to_timestamp](https://dlcdn.apache.org/spark/docs/3.5.1/api/python/reference/pyspark.sql/api/pyspark.sql.functions.try_to_timestamp.html) — conversion des données invalides.
- [pandas-market-calendars 4.4.2](https://pypi.org/project/pandas-market-calendars/4.4.2/) et [exchange-calendars 4.2.8](https://pypi.org/project/exchange-calendars/4.2.8/) — versions du calendrier utilisées par le driver.
- [NYSE, jours fériés et horaires](https://www.nyse.com/trade/hours-calendars) — séances et fermetures anticipées.
- [Opérateurs ensemblistes de Spark SQL 3.5.1](https://archive.apache.org/dist/spark/docs/3.5.1/sql-ref-syntax-qry-select-setops.html) — comparaison des deux Parquet avec `EXCEPT ALL`.
- [Contrat du système de fichiers Hadoop 3.3.6](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-common/filesystem/filesystem.html) et [FileContext](https://hadoop.apache.org/docs/r3.3.6/api/org/apache/hadoop/fs/FileContext.html) — création exclusive et renommage avec une destination exacte.

## Agrégation Gold

- [Partitionnement Parquet avec PySpark 3.5.1](https://archive.apache.org/dist/spark/docs/3.5.1/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrameWriter.partitionBy.html) — répertoires de partition selon les colonnes `year` et `month`.
- [Fenêtres Spark SQL 3.5.1](https://archive.apache.org/dist/spark/docs/3.5.1/sql-ref-syntax-qry-select-window.html) — `LAG` par symbole et ordre des séances.
- [Jointures Spark SQL 3.5.1](https://archive.apache.org/dist/spark/docs/3.5.1/sql-ref-syntax-qry-select-join.html) — conservation du marché par jointure gauche et recherche des agrégats orphelins par jointure anti.
