
import pandas as pd

from datetime import datetime
from decimal import Decimal

from Common_lib.oracle_connection import OracleConnection


class Source2BronzeWorker:

    def __init__(
        self,
        host,
        port,
        service_name,
        username,
        password,
        source_table,
        target_path,
        spark,
        isMode="fulload",
        batch_size=100_000,
        row_limit=None
    ):

        self.oracle = OracleConnection(
            host=host,
            port=port,
            service_name=service_name,
            username=username,
            password=password
        )

        self.source_table = source_table
        self.target_path = target_path
        self.spark = spark
        self.isMode = isMode.lower()
        self.batch_size = batch_size
        self.row_limit = row_limit

        if self.isMode not in ["fulload", "append"]:
            raise ValueError("isMode must be fulload or append")

    # --------------------------------------------------
    # 1. GENERATE MINIO PATH
    # --------------------------------------------------

    def get_target_path(self):

        today = datetime.now()

        table_name = self.source_table.split(".")[-1].lower()

        return (
            f"{self.target_path}"
            f"{today.year}/"
            f"{today.month:02d}/"
            f"{today.day:02d}/"
            f"{table_name}/"
        )

    # --------------------------------------------------
    # 2. EXTRACT DATA USING FETCHMANY
    # --------------------------------------------------

    def extract_data(self):

        connection = self.oracle.connect()
        cursor = connection.cursor()

        try:

            query = f"SELECT * FROM {self.source_table}"

            cursor.execute(query)

            columns = [col[0] for col in cursor.description]

            total_rows = 0

            while True:

                if self.row_limit is not None:

                    remaining = self.row_limit - total_rows

                    if remaining <= 0:
                        break

                    fetch_size = min(
                        self.batch_size,
                        remaining
                    )

                else:
                    fetch_size = self.batch_size

                rows = cursor.fetchmany(fetch_size)

                if not rows:
                    break

                pdf = pd.DataFrame(
                    rows,
                    columns=columns
                )

                total_rows += len(pdf)

                yield pdf

        finally:
            cursor.close()
            self.oracle.close()

    # --------------------------------------------------
    # 3. CONVERT UNSUPPORTED VALUES
    # --------------------------------------------------

    def normalize_data(self, pdf):

        for column in pdf.columns:

            pdf[column] = pdf[column].apply(
                lambda value: (
                    str(value)
                    if isinstance(value, (Decimal, bytes, bytearray))
                    else value
                )
            )

        return pdf

    # --------------------------------------------------
    # 4. CREATE SPARK DATAFRAME WITH FALLBACK
    # --------------------------------------------------

    def create_spark_dataframe(self, pdf):

        try:

            # First attempt: preserve original datatype
            df = self.spark.createDataFrame(pdf)

            return df, "original"

        except Exception as error:

            print(f"Datatype inference error: {error}")
            print("Retrying batch with String datatype...")

            # Second attempt: convert entire batch to String
            string_pdf = pdf.astype("string")

            df = self.spark.createDataFrame(string_pdf)

            return df, "string"

    # --------------------------------------------------
    # 5. LOAD DATA INTO BRONZE
    # --------------------------------------------------

    def load_data(self):

        target = self.get_target_path()

        total_rows = 0
        total_batches = 0
        string_batches = 0

        for batch_id, pdf in enumerate(
            self.extract_data()
        ):

            # Create Spark DataFrame
            df, data_type = self.create_spark_dataframe(pdf)

            # Write to MinIO
            if batch_id == 0:

                mode = (
                    "overwrite"
                    if self.isMode == "fulload"
                    else "append"
                )

            else:
                mode = "append"

            df.write \
                .mode(mode) \
                .parquet(target)

            total_rows += len(pdf)
            total_batches += 1

            if data_type == "string":
                string_batches += 1

            print(
                f"Batch {batch_id + 1} | "
                f"Rows: {len(pdf)} | "
                f"Datatype: {data_type} | "
                f"Mode: {mode}"
            )

        print("\n========== LOAD SUMMARY ==========")
        print(f"Source table  : {self.source_table}")
        print(f"Total batches : {total_batches}")
        print(f"Total rows    : {total_rows}")
        print(f"String batches: {string_batches}")
        print(f"Target path   : {target}")
        print("==================================")

    # --------------------------------------------------
    # 6. RUN ETL
    # --------------------------------------------------

    def run(self):

        self.load_data()
