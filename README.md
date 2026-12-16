# Asian Restaurant Sales — Big Data Analytics with Apache Spark

**Big Data Analysis 2026/27 · NOVA IMS · Group C**

| Member | Student number |
|---|---|
| Afonso Lince | 20241710 |
| Ana d'Água | 20241773 |
| Beatriz Calisto | 20241746 |
| Francisca Teixeira | 20241702 |
| Margarida Pereira | 20241777 |

---

## The project

We act as **BigDataCompany**, a consulting firm whose client is an **Asian restaurant in Nicosia, Cyprus** (Chinese, Indian and Japanese cuisine). The restaurant's point-of-sale (POS) exports were never analysed. We built a Spark prototype on **Databricks Free Edition** that turns them into trusted tables, business insights, a demand forecast, customer segments, network analysis and live alerts.

**Data**

| File | Content |
|---|---|
| `asian_restaurant.csv` | 84,109 invoice lines from 11,147 orders, 1 January – 31 December 2018 |
| `europe_air_routes.csv` | 18,111 European air routes between 983 airports (context: how visitors reach Cyprus) |

---

## Repository structure

| File | What it does | Runs on |
|---|---|---|
| `gc_config.py` | Shared configuration: table names, storage paths, helpers (`tbl`, `save_table`), plot style | imported by every notebook |
| `GC_01_Data_Engineering.ipynb` | Medallion pipeline (bronze → silver → gold) in Delta Lake: explicit schema, data-quality checks, quarantine, star schema, `MERGE`, `CHECK` constraints, `RESTORE` | Databricks |
| `GC_02_EDA_SparkSQL.ipynb` | Business analysis with SparkSQL and the DataFrame API; physical plans, UDFs, partitions and a scalability test | Databricks |
| `GC_03_Machine_Learning.ipynb` | Weekly demand forecast per product family (MLlib Pipeline, time-series cross-validation, MLflow) and customer segmentation (K-Means) | Databricks |
| `GC_04_Graphs.ipynb` | GraphFrames: air-route network (PageRank, motif finding, shortest paths, communities) and dish co-purchase network (menu bundles) | Google Colab |
| `GC_05_Streaming.ipynb` | Structured Streaming: live hourly KPIs and alerts that compare sales with the GC_03 forecast | Databricks |

---

## How to run

The notebooks must run **in this order**, because each one reads the tables written by the previous ones.

1. **Databricks Free Edition (serverless)**: put the five notebooks and `gc_config.py` in the same workspace folder (for example, a Git folder linked to this repository).
2. **`GC_01`**: run the first cell. It creates the schema `workspace.grupo_c` and the volumes `raw` and `stream`. Upload `asian_restaurant.csv` and `europe_air_routes.csv` to **Catalog → workspace → grupo_c → Volumes → raw**, then *Run all*.
3. **`GC_02`, `GC_03`, `GC_05`**: *Run all*, in this order. `GC_05` reads the forecast written by `GC_03`.
4. **`GC_04` in Google Colab**: GraphFrames needs a Java library that cannot be installed on serverless compute. Download the CSV files that the last cell of `GC_01` writes to the volume `export`, put them in Google Drive together with `gc_config.py` as described in `GC_04`, section 0, and *Run all*.

**Storage**: raw files live in Unity Catalog **volumes**; every bronze, silver and gold table is a managed **Delta table** in `workspace.grupo_c`.

> Databricks Git folders do not commit notebook outputs by default. The executed notebooks, with all outputs, are in the submitted `GC_project.zip`.

---

## Main results

| Area | Result |
|---|---|
| Data quality | No rows lost from bronze to silver; 18 quality checks; 2,068 suspicious records sent to quarantine with the reason (968 sales lines, 1,100 routes) |
| Two businesses | Average delivery order €45 vs €94 dine-in; 73% of delivery revenue between 17h and 21h; drinks are 0.4% of the delivery basket vs 18% dine-in |
| Forecast | Random Forest: 34.2% WAPE on Oct–Dec 2018 (unseen) vs 42.5% for the current rule ("same as last week"), i.e. 20% fewer errors; better in 18 of 19 families; no overfitting |
| Customers | 4 segments; loyal regulars are 17% of delivery customers but 44% of delivery revenue |
| Graphs | 84 airports fly direct to Larnaca/Paphos; 57% of direct flights come from the UK, Greece and Germany; 3 menu bundles, one per cuisine |
| Streaming | 91% of family-days within the forecast, 131 alerts in three months; stream and batch results match (716 hour-channel rows) |
| Scalability | 50× more data took 1.7× the time for the same query |

---

## Technologies

Apache Spark (PySpark, SparkSQL, MLlib, Structured Streaming) · Delta Lake · Databricks Free Edition with Unity Catalog · MLflow · GraphFrames · Google Colab · pandas and matplotlib for small results and charts.

## References

* Fourny, G. (2024). *The Big Data Textbook: Teaching large-scale databases in universities*, 2nd ed. ETH Zurich. https://ghislainfourny.github.io/big-data-textbook/
* Apache Spark documentation: https://spark.apache.org/docs/latest/
* Databricks documentation: https://docs.databricks.com/
* Course materials, Big Data Analysis 2026/27, NOVA IMS.
