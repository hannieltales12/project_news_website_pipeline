from pathlib import Path
from google.cloud import bigquery
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

from news_website_pipeline.tools.const.theguardian_package import (
    TheguardianPackage,
)


class LoadNewsTheguardianTask(BaseOperator):
    @apply_defaults
    def __init__(self, **kwargs):
        super().__init__(**kwargs)

    def execute(self, context) -> None:
        """ Method to load raw parquet files into BigQuery.
        """
        dag_id = context["task"].dag_id
        execution_date = context["ds_nodash"]

        raw_dir = Path(f"/opt/airflow/.storage/raw/{dag_id}/{execution_date}")

        client = bigquery.Client(project=TheguardianPackage.PROJECT_ID)

        self.log.info(
            "Loading RAW data from %s into BigQuery %s.%s.%s",
            raw_dir,
            TheguardianPackage.PROJECT_ID,
            TheguardianPackage.DATASET_ID,
            TheguardianPackage.TABLE_ID,
        )
        parquet_files = self._read_raw(raw_dir)

        self._load_parquet_to_bq(
            client,
            parquet_files,
            TheguardianPackage.PROJECT_ID,
            TheguardianPackage.DATASET_ID,
            TheguardianPackage.TABLE_ID,
        )

    def _read_raw(self, raw_dir: Path) -> list:
        """Method to read raw parquet files from local storage.

        Args:
            raw_dir (Path): directory where raw parquet files are stored.

        Returns:
            list: list of Path objects representing parquet files.

        Raises:
            Exception: If no parquet files are found in the specified directory.
        """

        parquet_files = list(raw_dir.glob("*.parquet"))

        if not parquet_files:
            raise Exception(f"No parquet files found in {raw_dir}")

        return parquet_files

    def _load_parquet_to_bq(
        self,
        client: bigquery.Client,
        parquet_files: list[Path],
        project_id: str,
        dataset_id: str,
        table_id: str,
    ) -> None:
        """Method to load parquet files into BigQuery.

        Args:
            client (bigquery.Client): BigQuery client instance.
            parquet_files (list[Path]): List of Path objects representing parquet files.
            project_id (str): GCP project ID.
            dataset_id (str): BigQuery dataset ID.
            table_id (str): BigQuery table ID.
        """

        table_ref = f"{project_id}.{dataset_id}.{table_id}"

        for fpath in parquet_files:
            self.log.info("Loading file into BigQuery: %s", fpath)

            job_config = bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.PARQUET,
                write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
                autodetect=True,
            )

            with open(fpath, "rb") as f:
                load_job = client.load_table_from_file(
                    f,
                    table_ref,
                    job_config=job_config,
                )

            result = load_job.result()
            self.log.info("Loaded %s rows from %s", result.output_rows, fpath)

        self.log.info("BigQuery load completed.")
