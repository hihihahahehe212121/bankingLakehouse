# bankingLakehouse
bankingLakehouse/
│
├── Common_lib/
│   ├── __init__.py
│   ├── config.py
│   ├── oracle_connection.py
│   └── spark_app.py
│
├── Worker_class/
│   ├── source2bronze_class.py
│   ├── raw2silver_class.py
│   └── bronze2gold_class.py
│
└── Pipeline/
    ├── pipeline_load_data_to_bronze.py
    └── pipeline_load_flat_file_to_lakehouse.py
