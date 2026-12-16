class Config:

    # Spark Master
    SPARK_MASTER_URL = "spark://spark-master-svc:7077"

    # Spark Driver
    SPARK_DRIVER_MEMORY = "1g"
    SPARK_DRIVER_BIND_ADDRESS = "0.0.0.0"
    SPARK_DRIVER_HOST = "<NOTEBOOK_REACHABLE_IP>" #get id of NB in Jupyter
    SPARK_DRIVER_PORT = "37000"
    SPARK_DRIVER_BLOCK_MANAGER_PORT = "37001"

    # Spark Executor
    SPARK_CORES_MAX = "1"
    SPARK_EXECUTOR_CORES = "1"
    SPARK_EXECUTOR_MEMORY = "2g"

    #oracle connection
    ORACLE_HOST = "your_host"
    ORACLE_PORT = 1521
    ORACLE_SERVICE_NAME = "your_service"
    ORACLE_USERNAME = "your_username"
    ORACLE_PASSWORD = "your_password"
    ORACLE_DRIVER = "oracle.jdbc.OracleDriver"

    # LAKEHOUSE PATH
    BRONZE_PATH = "/bronze/"
    SILVER_PATH = "/silver/"
    GOLD_PATH = "/gold/"

    # METADATA
    METADATA_TABLE = "ETL_METADATA"
    ETL_LOG_TABLE = "ETL_EXECUTION_LOG"
