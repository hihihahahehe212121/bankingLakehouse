
from datetime import datetime

from lib import Config

from Worker_class.spark_app import SparkApp
from Worker_class.source2bronze_class import Source2BronzeWorker
from Worker_class.bronze2silver_class import Bronze2SilverClass
from Worker_class.silver2gold_class import Silver2GoldClass


class PipelineLoadTableToLakehouse:

    def __init__(
        self,
        source_table,
        isMode="fulload",
        batch_size=100_000,
        row_limit=None
    ):

        self.source_table = source_table
        self.isMode = isMode.lower()
        self.batch_size = batch_size
        self.row_limit = row_limit

        # Initialize Spark
        self.spark_app = SparkApp()
        self.spark = self.spark_app.get_spark_session()

        # Table name
        self.table_name = (
            self.source_table.split(".")[-1].lower()
        )

        # Load date
        self.load_date = datetime.now()

        # Bronze path
        self.bronze_path = (
            f"{Config.BRONZE_PATH.rstrip('/')}/"
            f"{self.load_date.year}/"
            f"{self.load_date.month:02d}/"
            f"{self.load_date.day:02d}/"
            f"{self.table_name}/"
        )

        # Silver and Gold table
        self.silver_table = f"silver.{self.table_name}"
        self.gold_table = f"gold.{self.table_name}"

    # --------------------------------------------------
    # 1. ORACLE TO BRONZE
    # --------------------------------------------------

    def load_to_bronze(self):

        worker = Source2BronzeWorker(
            host=Config.ORACLE_HOST,
            port=Config.ORACLE_PORT,
            service_name=Config.ORACLE_SERVICE_NAME,
            username=Config.ORACLE_USERNAME,
            password=Config.ORACLE_PASSWORD,
            source_table=self.source_table,
            target_path=Config.BRONZE_PATH,
            spark=self.spark,
            isMode=self.isMode,
            batch_size=self.batch_size,
            row_limit=self.row_limit
        )

        worker.run()

        print("Oracle to Bronze completed")

    # --------------------------------------------------
    # 2. BRONZE TO SILVER
    # --------------------------------------------------

    def load_to_silver(self):

        worker = Bronze2SilverClass(
            spark=self.spark,
            source_path=self.bronze_path,
            target_table=self.silver_table,
            isMode="overwrite"
        )

        worker.run()

        print("Bronze to Silver completed")

    # --------------------------------------------------
    # 3. SILVER TO GOLD
    # --------------------------------------------------

    def load_to_gold(self):

        worker = Silver2GoldClass(
            spark=self.spark,
            source_table=self.silver_table,
            target_table=self.gold_table,
            isMode="overwrite"
        )

        worker.run()

        print("Silver to Gold completed")

    # --------------------------------------------------
    # 4. EXECUTE PIPELINE
    # --------------------------------------------------

    def run(self):

        try:

            print(
                f"Starting pipeline: {self.source_table}"
            )

            self.load_to_bronze()

            self.load_to_silver()

            self.load_to_gold()

            print(
                f"Pipeline completed: {self.source_table}"
            )

        except Exception as error:

            print(
                f"Pipeline failed: {self.source_table}"
            )

            raise error
