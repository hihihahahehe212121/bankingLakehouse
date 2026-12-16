
from datetime import datetime


class Bronze2SilverClass:

    def __init__(
        self,
        spark,
        source_path,
        target_table,
        isMode="overwrite"
    ):

        self.spark = spark
        self.source_path = source_path
        self.target_table = target_table
        self.isMode = isMode.lower()

        if self.isMode not in ["overwrite", "append"]:
            raise ValueError(
                "isMode must be overwrite or append"
            )

    # 1. Read data from Bronze
    def read_bronze(self):

        df = self.spark.read.parquet(
            self.source_path
        )

        return df

    # 2. Basic data cleaning
    def transform_data(self, df):

        # Remove duplicate rows
        df = df.dropDuplicates()

        # Remove rows where all columns are NULL
        columns = df.columns

        df = df.dropna(
            how="all",
            subset=columns
        )

        return df

    # 3. Write data to Silver Iceberg
    def write_silver(self, df):

        writer = df.writeTo(
            self.target_table
        )

        if self.isMode == "overwrite":
            writer.createOrReplace()

        else:
            writer.append()

    # 4. Run ETL
    def run(self):

        df = self.read_bronze()

        df = self.transform_data(df)

        self.write_silver(df)

        print(
            f"Bronze to Silver completed: "
            f"{self.target_table}"
        )
