
#Bronze (MinIO) -> ReadFlatFileClass -> Spark DataFrame -> Transform / Validate -> Silver (Iceberg)

class ReadFlatFileClass:

    def __init__(
        self,
        spark,
        bronze_file_path,
        target_table,
        file_type=None,
        isMode="overwrite",
        sheet_name="Sheet1",
        row_tag=None,
        header=True
    ):
        self.spark = spark
        self.bronze_file_path = bronze_file_path
        self.target_table = target_table
        self.file_type = (
            file_type.lower()
            if file_type
            else bronze_file_path.split(".")[-1].lower()
        )

        self.isMode = isMode.lower()
        self.sheet_name = sheet_name
        self.row_tag = row_tag
        self.header = header

        if self.isMode not in ["overwrite", "append"]:
            raise ValueError("isMode must be overwrite or append")

        if self.file_type not in ["csv", "excel", "xlsx", "xls", "xml", "pdf"]:
            raise ValueError(f"Unsupported file type: {self.file_type}")

    # -------------------------
    # READ CSV
    # -------------------------
    def read_csv(self):

        return (
            self.spark.read
            .format("csv")
            .option("header", self.header)
            .option("inferSchema", "true")
            .option("mode", "PERMISSIVE")
            .option("encoding", "UTF-8")
            .load(self.bronze_file_path)
        )

    # -------------------------
    # READ EXCEL
    # -------------------------
    def read_excel(self):

        return (
            self.spark.read
            .format("excel")
            .option("header", self.header)
            .option("inferSchema", "true")
            .option("dataAddress", f"'{self.sheet_name}'!A1")
            .load(self.bronze_file_path)
        )

    # -------------------------
    # READ XML
    # -------------------------
    def read_xml(self):

        if not self.row_tag:
            raise ValueError("row_tag is required when reading XML")

        return (
            self.spark.read
            .format("xml")
            .option("rowTag", self.row_tag)
            .option("inferSchema", "true")
            .load(self.bronze_file_path)
        )

    # -------------------------
    # READ PDF
    # -------------------------
    def read_pdf(self):

        return (
            self.spark.read
            .format("pdf")
            .load(self.bronze_file_path)
        )

    # -------------------------
    # SELECT READER
    # -------------------------
    def read_file(self):

        if self.file_type == "csv":
            return self.read_csv()

        elif self.file_type in ["excel", "xlsx", "xls"]:
            return self.read_excel()

        elif self.file_type == "xml":
            return self.read_xml()

        elif self.file_type == "pdf":
            return self.read_pdf()

    # -------------------------
    # TRANSFORM
    # -------------------------
    def transform_data(self, df):

        # Add business cleaning rules here
        return df

    # -------------------------
    # WRITE TO SILVER
    # -------------------------
    def write_silver(self, df):

        writer = df.writeTo(self.target_table)

        if self.isMode == "overwrite":
            writer.createOrReplace()

        else:
            writer.append()

    # -------------------------
    # RUN
    # -------------------------
    def run(self):

        df = self.read_file()

        df = self.transform_data(df)

        self.write_silver(df)

        print(
            f"Flat file loaded successfully: "
            f"{self.bronze_file_path} -> {self.target_table}"
        )
