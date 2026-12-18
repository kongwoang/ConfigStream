# ConfigStream diagrams

Open [configstream.drawio](configstream.drawio) in diagrams.net. Each tab corresponds to a figure in Chapter 2 of the [report](../ConfigStream.pdf).

| Figure | What the arrows show | Implementation |
| --- | --- | --- |
| [2.1 Architecture](../images/pipeline.png) | Data flow to the two dashboard views | [Router publication](../../infra/lakehouse/pipeline.py) and [RPKI publication](../../infra/k8s/scripts/rpki_demo.py) |
| [2.2 Router recovery](../images/router-recovery.png) | Requests and responses before and after the driver stops | [Fault injection](../../infra/k8s/application.py) and [recovery checks](../../infra/k8s/scripts/router_demo.py) |
| [2.3 RPKI replay](../images/rpki-sequence.png) | Calls made by the programs that run under the two Airflow tasks | [DAG](../../infra/airflow/dags/rpki.py), [Spark job](../../src/spark/rpki_job.py) and [SQL checks](../../infra/lakehouse/rpki.py) |
| [2.4 Table lineage](../images/table-lineage.png) | Dependencies between stored data, checks and dbt models | [Iceberg tables](../../infra/lakehouse/tables.py) and [dbt SQL](../../infra/lakehouse/dbt/models/) |

The figures use the saved [router run](../../frontend/public/research/lakehouse.json) and [RPKI run](../../frontend/public/research/rpki-mart.json). The lineage diagram follows the code and model definitions.

To update the report, export all four pages as one cropped PDF in tab order. The LaTeX source reads each page of `report_assets/configstream-flows.pdf` separately. Export individual pages as PNG for the links above.

Brand marks come from [Simple Icons](https://github.com/simple-icons/simple-icons/tree/14.15.0/icons), [Apache Airflow](https://airflow.apache.org/favicons/android-192x192.png) and [Apache Iceberg](https://iceberg.apache.org/assets/images/favicon-96x96.png).
