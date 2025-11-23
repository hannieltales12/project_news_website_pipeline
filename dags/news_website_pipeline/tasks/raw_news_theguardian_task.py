import os
from pyspark.sql import SparkSession, DataFrame
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class RawNewsTheguardianTask(BaseOperator):
    @apply_defaults
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.spark = (
            SparkSession.builder.appName("RawNewsTransformation")
            .master("local[*]")
            .getOrCreate()
        )

    def execute(self, context) -> None:
        """
        Method responsible for transforming data from landing layer to raw layer
        """

        dag_id = context["task"].dag_id
        execution_date = context["ds_nodash"]

        self.log.info(
            f"Starting RAW transformation for dag={dag_id}, ds={execution_date}"
        )

        landing_dir = (
            f"/opt/airflow/.storage/landing/{dag_id}/{execution_date}"
        )
        raw_dir = f"/opt/airflow/.storage/raw/{dag_id}/{execution_date}"

        df = self._read_landing(landing_dir)
        self._save_data(df, raw_dir)

    def _read_landing(self, input_dir: str) -> DataFrame:
        """
        Read data in the json format at landing layer
        Args:
            input_dir (str): Path to landing data

        Returns:
            DataFrame: Spark DataFrame containing the landing data
        """
        try:
            self.log.info("Reading JSON from landing: %s", input_dir)
            df = self.spark.read.option("multiLine", True).json(input_dir)
            return df

        except Exception as e:
            raise Exception(f"Error reading landing data: {e}")

    def _save_data(self, dataframe: DataFrame, output_path: str) -> None:
        """
        Save data in parquet format at raw layer
        Args:
            dataframe (DataFrame): Spark DataFrame to be saved
            output_path (str): Path to save the raw data
        """
        try:
            self.log.info("Writing RAW Parquet to: %s", output_path)

            os.makedirs(output_path, exist_ok=True)

            dataframe.write.mode("overwrite").parquet(output_path)

            self.log.info("RAW transformation completed successfully.")
            self.spark.stop()

        except Exception as e:
            raise Exception(f"Error saving RAW data: {e}")
