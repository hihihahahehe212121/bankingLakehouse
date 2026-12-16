
import pandas as pd
import s3fs

from datetime import datetime
from Common_lib.oracle_connection import OracleConnection


class Source2BronzeClass:

    def __init__(
        self,
        source_table,
        target_path,
        storage_options,
        isMode="fulload",
        batch_size=100_000,
        row_limit=None
    ):

        # Oracle connection
        self.oracle = OracleConnection(
            host=Config.ORACLE_HOST,
            port=Config.ORACLE_PORT,
            service_name=Config.ORACLE_SERVICE_NAME,
            username=Config.ORACLE_USERNAME,
            password=Config.ORACLE_PASSWORD
        )

        # Source configuration
        self.source_table = source_table
        self.isMode = isMode.lower()
        self.batch_size = batch_size
        self.row_limit = row_limit

        if self.isMode not in ["fulload", "append"]:
            raise ValueError("isMode must be 'fulload' or 'append'")

        # Run information
        self.run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.load_date = datetime.now()

        # MinIO configuration is injected from SparkApp
        self.target_path = target_path.rstrip("/")

        if self.target_path.startswith("s3a://"):
            self.target_path = self.target_path.replace(
                "s3a://", "s3://", 1
            )

        self.storage_options = storage_options

        # Filesystem uses the same injected credentials
        self.fs = s3fs.S3FileSystem(
            key=storage_options["key"],
            secret=storage_options["secret"],
            client_kwargs=storage_options["client_kwargs"]
        )

    # --------------------------------------------------
    # 1. GET TARGET PATH
    # --------------------------------------------------

    def get_target_path(self):

        table_name = self.source_table.split(".")[-1].lower()

        return (
            f"{self.target_path}/"
            f"{self.load_date.year}/"
            f"{self.load_date.month:02d}/"
            f"{self.load_date.day:02d}/"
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

            columns = [
                column[0]
                for column in cursor.description
            ]

            total_rows = 0
            batch_id = 0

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

                batch_id += 1
                total_rows += len(rows)

                pdf = pd.DataFrame(
                    rows,
                    columns=columns
                )

                print(
                    f"Extract batch {batch_id} | "
                    f"Rows: {len(pdf)} | "
                    f"Total: {total_rows}"
                )

                yield batch_id, pdf

        finally:
            cursor.close()
            self.oracle.close()

    # --------------------------------------------------
    # 3. CONVERT BATCH TO STRING
    # --------------------------------------------------

    def convert_to_string(self, pdf):

        return pdf.astype("string")

    # --------------------------------------------------
    # 4. WRITE PARQUET
    # --------------------------------------------------

    def write_parquet(self, pdf, file_path):

        try:

            pdf.to_parquet(
                file_path,
                engine="pyarrow",
                storage_options=self.storage_options,
                index=False
            )

            return "original"

        except Exception as error:

            print(f"Parquet write error: {error}")
            print("Retrying with String data types...")

            file_key = (
                file_path
                .replace("s3://", "")
                .replace("s3a://", "")
            )

            if self.fs.exists(file_key):
                self.fs.rm(file_key)

            string_df = self.convert_to_string(pdf)

            string_df.to_parquet(
                file_path,
                engine="pyarrow",
                storage_options=self.storage_options,
                index=False
            )

            return "string"

    # --------------------------------------------------
    # 5. LOAD DATA TO BRONZE
    # --------------------------------------------------

    def load_data(self):

        target = self.get_target_path()

        target_key = (
            target
            .replace("s3://", "")
            .replace("s3a://", "")
        )

        if self.isMode == "fulload":

            if self.fs.exists(target_key):
                self.fs.rm(
                    target_key,
                    recursive=True
                )

        total_rows = 0
        total_batches = 0
        string_batches = 0

        for batch_id, pdf in self.extract_data():

            file_path = (
                f"{target}"
                f"batch_{self.run_id}_{batch_id:05d}.parquet"
            )

            data_type = self.write_parquet(
                pdf,
                file_path
            )

            total_rows += len(pdf)
            total_batches += 1

            if data_type == "string":
                string_batches += 1

            memory_mb = (
                pdf.memory_usage(deep=True).sum()
                / (1024 ** 2)
            )

            print(
                f"Loaded batch {batch_id} | "
                f"Rows: {len(pdf)} | "
                f"Memory: {memory_mb:.2f} MB | "
                f"Type: {data_type}"
            )

        print("\n========== LOAD SUMMARY ==========")
        print(f"Source table  : {self.source_table}")
        print(f"Total batches : {total_batches}")
        print(f"Total rows    : {total_rows}")
        print(f"String batches: {string_batches}")
        print(f"Target path   : {target}")
        print("==================================")

    # --------------------------------------------------
    # 6. RUN
    # --------------------------------------------------

    def run(self):

        self.load_data()
