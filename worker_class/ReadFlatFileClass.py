
import os
import tempfile
import pandas as pd
import pdfplumber

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)


class ReadFlatFileClass:

    def __init__(
        self,
        spark,
        bronze_file_path,
        target_table,
        file_type=None,
        sheet_name=0,
        encoding="utf-8",
        delimiter=",",
        isMode="overwrite"
    ):

        self.spark = spark
        self.bronze_file_path = bronze_file_path
        self.target_table = target_table

        self.file_type = (
            file_type.lower()
            if file_type
            else os.path.splitext(bronze_file_path)[1][1:].lower()
        )

        self.sheet_name = sheet_name
        self.encoding = encoding
        self.delimiter = delimiter
        self.isMode = isMode.lower()

        if self.isMode not in ["overwrite", "append"]:
            raise ValueError(
                "isMode must be overwrite or append"
            )

        if self.file_type not in [
            "csv", "xlsx", "xls", "xml", "pdf"
        ]:
            raise ValueError(
                f"Unsupported file type: {self.file_type}"
            )

    # 1. Read CSV directly from Bronze using Spark

    def read_csv(self):

        return self.spark.read \
            .option("header", True) \
            .option("delimiter", self.delimiter) \
            .option("encoding", self.encoding) \
            .option("inferSchema", True) \
            .csv(self.bronze_file_path)

    # 2. Read XML directly from Bronze using Spark

    def read_xml(self):

        return self.spark.read \
            .format("xml") \
            .option("inferSchema", True) \
            .load(self.bronze_file_path)

    # 3. Read Excel using Pandas

    def read_excel(self):

        with tempfile.NamedTemporaryFile(
            suffix="." + self.file_type,
            delete=False
        ) as temp_file:

            local_path = temp_file.name

        try:

            # Read Excel bytes through Spark
            file_data = self.spark.sparkContext \
                .binaryFiles(self.bronze_file_path) \
                .first()[1]

            with open(local_path, "wb") as file:
                file.write(file_data)

            return pd.read_excel(
                local_path,
                sheet_name=self.sheet_name
            )

        finally:

            if os.path.exists(local_path):
                os.remove(local_path)

    # 4. Read PDF using pdfplumber

    def read_pdf(self):

        with tempfile.NamedTemporaryFile(
            suffix=".pdf",
            delete=False
        ) as temp_file:

            local_path = temp_file.name

        try:

            file_data = self.spark.sparkContext \
                .binaryFiles(self.bronze_file_path) \
                .first()[1]

            with open(local_path, "wb") as file:
                file.write(file_data)

            table_rows = []
            text_rows = []

            with pdfplumber.open(local_path) as pdf:

                for page_number, page in enumerate(
                    pdf.pages, start=1
                ):

                    tables = page.extract_tables()

                    for table_number, table in enumerate(
                        tables, start=1
                    ):

                        for row in table:

                            table_rows.append({
                                "page_number": page_number,
                                "table_number": table_number,
                                "row_data": row
                            })

                    if not tables:

                        text_rows.append({
                            "page_number": page_number,
                            "text": page.extract_text()
                        })

            if table_rows:

                max_columns = max(
                    len(item["row_data"])
                    for item in table_rows
                )

                data = []

                for item in table_rows:

                    row = item["row_data"]
                    row = row + [None] * (
                        max_columns - len(row)
                    )

                    data.append([
                        item["page_number"],
                        item["table_number"]
                    ] + row)

                columns = [
                    "page_number",
                    "table_number"
                ] + [
                    f"column_{i}"
                    for i in range(1, max_columns + 1)
                ]

                return pd.DataFrame(
                    data,
                    columns=columns
                )

            return pd.DataFrame(text_rows)

        finally:

            if os.path.exists(local_path):
                os.remove(local_path)

    # 5. Select reader

    def read_file(self):

        if self.file_type == "csv":
            return self.read_csv()

        elif self.file_type == "xml":
            return self.read_xml()

        elif self.file_type in ["xlsx", "xls"]:
            return self.read_excel()

        elif self.file_type == "pdf":
            return self.read_pdf()

    # 6. Convert Pandas DataFrame to Spark DataFrame

    def to_spark_dataframe(self, pdf):

        if pdf.empty:
            raise ValueError("No readable data found in file")

        try:

            return self.spark.createDataFrame(pdf)

        except Exception as error:

            print("Schema inference failed:", error)
            print("Fallback: convert all columns to StringType")

            pdf = pdf.astype(object).where(
                pd.notna(pdf),
                None
            )

            for column in pdf.columns:

                pdf[column] = pdf[column].apply(
                    lambda value: (
                        str(value) if value is not None else None
                    )
                )

            schema = StructType([
                StructField(
                    str(column),
                    StringType(),
                    True
                )
                for column in pdf.columns
            ])

            return self.spark.createDataFrame(
                pdf,
                schema=schema
            )

    # 7. Transform data

    def transform_data(self, df):

        df = df.dropDuplicates()

        df = df.dropna(
            how="all",
            subset=df.columns
        )

        return df

    # 8. Write to Silver Iceberg

    def write_silver(self, df):

        writer = df.writeTo(self.target_table)

        if self.isMode == "overwrite":

            writer.createOrReplace()

        else:

            writer.append()

        print(
            f"Silver load completed: {self.target_table}"
        )

    # 9. Main execution

    def run(self):

        data = self.read_file()

        # CSV and XML already return Spark DataFrame
        if isinstance(data, pd.DataFrame):

            df = self.to_spark_dataframe(data)

        else:

            df = data

        df = self.transform_data(df)

        self.write_silver(df)

        return df
