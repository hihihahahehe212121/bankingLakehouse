
class SparkApp:

    def __init__(
        self,
        app_name=Config.SPARK_APP_NAME,
        master_url=Config.SPARK_MASTER_URL,
        driver_bindAddress=Config.SPARK_DRIVER_BIND_ADDRESS,
        driver_host=Config.SPARK_DRIVER_HOST,
        driver_port=Config.SPARK_DRIVER_PORT,
        pyspark_python_url=Config.PYSPARK_PYTHON_URL,
        driver_python_url=Config.DRIVER_PYTHON_URL
    ):

        self.app_name = app_name
        self.master_url = master_url
        self.driver_bindAddress = driver_bindAddress
        self.driver_host = driver_host
        self.driver_port = driver_port
        self.pyspark_python_url = pyspark_python_url
        self.driver_python_url = driver_python_url

        self._spark = None

    def start(self):

        self._spark = (
            SparkSession.builder
            .appName(self.app_name)
            .master(self.master_url)
            .config("spark.driver.bindAddress", self.driver_bindAddress)
            .config("spark.driver.host", self.driver_host)
            .config("spark.driver.port", self.driver_port)
            .config("spark.pyspark.python", self.pyspark_python_url)
            .config("spark.pyspark.driver.python", self.driver_python_url)
            .config("spark.cores.max", "1")
            .config("spark.executor.cores", "1")
            .config("spark.executor.memory", "512m")
            .getOrCreate()
        )

        return self._spark

    def stop(self):

        if self._spark is not None:
            self._spark.stop()
            self._spark = None
