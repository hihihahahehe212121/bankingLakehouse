
from Worker_class.spark_app import SparkApp
from Worker_class.read_flat_file_class import ReadFlatFileClass


class PipelineLoadFlatFileToLakehouse:

    def __init__(
        self,
        bronze_file_path,
        target_table,
        file_type=None,
        isMode="overwrite",
        sheet_name="Sheet1",
        row_tag=None,
        header=True
    ):

        self.bronze_file_path = bronze_file_path
        self.target_table = target_table
        self.file_type = file_type
        self.isMode = isMode
        self.sheet_name = sheet_name
        self.row_tag = row_tag
        self.header = header

        # Initialize Spark
        self.spark_app = SparkApp()
        self.spark = self.spark_app.get_spark_session()

    # -------------------------
    # LOAD BRONZE TO SILVER
    # -------------------------
    def load_to_silver(self):

        worker = ReadFlatFileClass(
            spark=self.spark,
            bronze_file_path=self.bronze_file_path,
            target_table=self.target_table,
            file_type=self.file_type,
            isMode=self.isMode,
            sheet_name=self.sheet_name,
            row_tag=self.row_tag,
            header=self.header
        )

        worker.run()

    # -------------------------
    # RUN PIPELINE
    # -------------------------
    def run(self):

        try:
            print("Starting Flat File Pipeline...")

            self.load_to_silver()

            print(
                f"Pipeline completed successfully: "
                f"{self.bronze_file_path} -> {self.target_table}"
            )

        except Exception as error:

            print(f"Pipeline failed: {error}")
            raise

        finally:
            # Close Spark session
            self.spark.stop()
