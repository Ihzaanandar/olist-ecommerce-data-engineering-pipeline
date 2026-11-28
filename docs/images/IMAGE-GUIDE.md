# README visual assets

All files in this folder are intended for the GitHub README and project documentation.

## Generated diagrams
- `hero-banner.png`: decorative project banner; not a screenshot of the running system.
- `architecture-overview.png`: authored overview of the implemented batch pipeline.
- `airflow-task-flow.png`: the 12 sequential Airflow tasks used by the DAG.
- `data-warehouse-schemas.png`: overview of the staging, dimensional warehouse, and analytics schemas.
- `validation-summary.png`: summary of the latest recorded successful validation.
- `dataset-row-counts.png`: source row counts from the dataset profiling results.

## Actual implementation screenshots
- `docker-compose-runtime.png`: Docker Desktop runtime view supplied by the project team.
- `airflow-success-dag.png`: Airflow DAG run view supplied by the project team.
- `airflow-final-validation-log.png`: Airflow validation task screenshot supplied by the project team.
- `postgresql-staging-tables.png`: pgAdmin staging table listing supplied by the project team.
- `postgresql-dimension-fact-tables.png`: pgAdmin dimensional and fact table listing supplied by the project team.
- `postgresql-analytics-views.png`: pgAdmin analytics view listing supplied by the project team.
- `powerbi-executive-overview.png`: Power BI Executive Overview screenshot supplied by the project team.
- `pipeline-validation-report.png`: validation report opened in the project editor, supplied by the project team.

Use relative links such as `![Architecture](docs/images/architecture-overview.png)` in the repository root README. The generated diagrams explain the design; the implementation screenshots are the evidence of the local project run.
