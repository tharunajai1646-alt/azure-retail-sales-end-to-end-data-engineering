# Retail sales analytics with Azure Databricks and Power BI

How do sales vary by store, product and month? This project joins retail purchases to product prices and store locations, then builds a daily sales table for Power BI.

| Period | Transactions | Units | Sales | Average per transaction |
|---|---:|---:|---:|---:|
| 10 Jul 2024 – 8 Jun 2025 | 30 | 101 | 134,570.74 | 4,485.69 |

The source has no currency field. Each transaction ID represents one purchase of a single product. Sales equal quantity multiplied by the listed price. The sample contains no discount or tax fields.

## Pipeline

~~~mermaid
flowchart LR
    A[Four CSV files] --> B[ADLS Gen2 raw]
    B --> P[Bronze Parquet] --> C[PySpark joins and Silver Delta]
    D[Reference CSV] --> C
    C --> E[Gold Delta]
    E --> G[Databricks SQL] --> F[Power BI]
~~~

The [Databricks notebook](notebooks/retail_delta.ipynb) and [Python source](notebooks/retail_delta.py) contain the same pipeline. The original workspace notebook supplied the Bronze reads, Silver type conversions, customer deduplication, joins, and Gold aggregation. The original uses WASBS paths for these layers. This version uses ADLS Gen2 paths, stages CSVs as Parquet, retains only customer IDs, and replaces repeated overwrite experiments with separate Delta directories. Credentials, outputs and workspace metadata are excluded.

Gold groups sales by day, product and store. Each group reports units, revenue, distinct transactions and mean transaction amount. The notebook checks the result against [the supplied extract](data/expected/Final_data.csv) to the cent before writing Gold. This check assumes the bundled dataset.

The earlier [CSV reconstruction](notebooks/retail_sales.py) is an optional independent comparison that produces Parquet. Run only the Delta notebook for the main workflow.

## Run the sample

1. From the repository root run **pwsh -File verify.ps1** for an independent local check. Every transaction in this sample has a unique date/product/store combination.
2. Use an existing Azure storage account with hierarchical namespace enabled and a private container. Sign in with **az login** using Azure CLI and select the intended subscription. The uploader needs permission to write blobs in that container.
3. Run **pwsh -File upload.ps1 -Account YOURACCOUNT -Container YOURCONTAINER**. This uploads five CSVs under the retail-sales directory and prints the notebook root. Existing blobs are protected against overwrite.
4. In Azure Databricks, use compute with access to the ADLS path. For Unity Catalog, configure an external location backed by a storage credential with read and write access. Grant the running identity READ FILES and WRITE FILES there.
5. Import **notebooks/retail_delta.py** as a Databricks source notebook. Create a text widget named **root** with the printed value, or supply it as a notebook task parameter. Run all cells. Use an empty project directory. The notebook stops if any target already exists, including after a partial run. Use a fresh container for a retry.
6. Follow [the report guide](powerbi/README.md) to load the result and check the visuals.

## Data handling

The sample customer file retains only the key used for validation. Customer IDs are linkable across files. Review data sharing rights before public release. The original PBIX contains an embedded model and is kept outside Git. No Azure credentials are required in this repository.

