
class Silver2GoldClass:

    def __init__(
        self,
        spark,
        source_table,
        target_table,
        isMode="overwrite"
    ):

        self.spark = spark
        self.source_table = source_table
        self.target_table = target_table
        self.isMode = isMode.lower()

        if self.isMode not in ["overwrite", "append"]:
            raise ValueError(
                "isMode must be overwrite or append"
            )

    # 1. Read data from Silver
    def read_silver(self):

        df = self.spark.read.table(
            self.source_table
        )

        return df

    # 2. Transform data
    def transform_data(self, df):

        # Add processing timestamp
        from pyspark.sql.functions import current_timestamp

        df = df.withColumn(
            "processing_time",
            current_timestamp()
        )

        return df

    # 3. Write data to Gold
    def write_gold(self, df):

        writer = df.writeTo(
            self.target_table
        )

        if self.isMode == "overwrite":
            writer.createOrReplace()

        else:
            writer.append()

    # 4. Run ETL
    def run(self):

        df = self.read_silver()

        df = self.transform_data(df)

        self.write_gold(df)

        print(
            f"Silver to Gold completed: "
            f"{self.target_table}"
        )
