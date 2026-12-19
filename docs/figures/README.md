# Figures

Open [configstream.drawio](configstream.drawio) in diagrams.net. The tabs match the four architecture figures in the report.

| Figure | Preview | Main code |
| --- | --- | --- |
| 2.1 Architecture | [pipeline.png](../images/pipeline.png) | `infra/lakehouse/pipeline.py` |
| 2.2 Router recovery | [router-recovery.png](../images/router-recovery.png) | `infra/k8s/scripts/router_demo.py` |
| 2.3 RPKI replay | [rpki-sequence.png](../images/rpki-sequence.png) | `infra/airflow/dags/rpki.py`, `src/spark/rpki_job.py` |
| 2.4 Table lineage | [table-lineage.png](../images/table-lineage.png) | `infra/lakehouse/tables.py`, dbt models |

To update the report, export all four Draw.io pages as one cropped PDF in tab order. Export separate PNGs for the previews.
