| Box | What happens | Read more |
|---|---|---|
| **4 source files** | The four source files in data/input: three CSV files and one Excel file. Setup converts them to CSV; `bin/demo upload` copies them to MinIO. | [The shared first leg](#path-load) |
| **cpdctl on Spark** | Loads each CSV into an Iceberg raw table with a Spark ingestion job on the cluster. dbt never loads raw data. | [The shared first leg](#path-load) |
| **Kafka topics** | A producer sends every CSV row to one of four Kafka topics as Avro. | [The Kafka path](#path-kafka) |
| **dbt_lh_01_raw** | Four raw tables for the dbt path, loaded by cpdctl. | [The dbt path](#path-dbt) |
| **spark_lh_01_raw** | Four raw tables for the Spark path, loaded by cpdctl from the same CSV files. | [The Spark path](#path-spark) |
| **dbt_lh_02_bronze** | dbt adds three metadata columns to each raw table, on Presto. | [What each path does](#step-1) |
| **spark_lh_02_bronze** | The PySpark job writes the Bronze tables. | [What each path does](#step-2) |
| **kafka_lh_02_bronze** | The Kafka Connect Iceberg sink writes Bronze directly. This path has no raw layer. | [What each path does](#step-3) |
| **dbt_lh_03_silver** | dbt cleans, types and enriches the data: derived delays, scrap rates, month partitions. | [What each path does](#step-4) |
| **spark_lh_03_silver** | The same Silver logic, written in PySpark. | [The Spark path](#path-spark) |
| **kafka_lh_03_silver** | A Spark MERGE job builds Silver incrementally from the Bronze tables. | [What each path does](#step-6) |
| **dbt_lh_04_gold** | Three Gold marts: a quality KPI table and two views. | [What each path does](#step-5) |
| **spark_lh_04_gold** | The same three Gold marts, all as tables. | [The Spark path](#path-spark) |
| **kafka_lh_04_gold** | The same three Gold marts, built by the MERGE job. | [The Kafka path](#path-kafka) |
| **Metabase** | Five dashboards per path read the Gold, Silver and Bronze tables through Presto. | [Check Metabase](verify.md#check-metabase) |
| **IBM Knowledge Catalog** | IBM Knowledge Catalog puts business terms and data classes on columns. Switch it on with --enable-governance. | [Check IBM Knowledge Catalog](verify.md#check-ikc) |
