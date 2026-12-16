import oracledb


class OracleConnection:

    def __init__(self, host, port, service_name, username, password):
        # Lưu thông tin kết nối Oracle
        self.host = host
        self.port = port
        self.service_name = service_name
        self.username = username
        self.password = password

        # Giữ connection để tái sử dụng
        self.connection = None

    def connect(self):
        # Nếu đã có connection và vẫn hoạt động thì tái sử dụng
        if self.connection is not None:
            try:
                self.connection.ping()
                return self.connection
            except oracledb.Error:
                self.connection = None

        # Tạo DSN từ host, port và service name
        dsn = oracledb.makedsn(
            self.host,
            self.port,
            service_name=self.service_name
        )

        # Tạo Oracle connection
        self.connection = oracledb.connect(
            user=self.username,
            password=self.password,
            dsn=dsn
        )

        return self.connection

    def execute_query(self, sql, params=None):
        # Lấy connection hiện có hoặc tạo mới
        connection = self.connect()

        # Tạo cursor để thực thi SQL
        cursor = connection.cursor()

        # Thực thi SQL với parameters nếu có
        cursor.execute(sql, params or {})

        # Trả cursor để bên ngoài fetch dữ liệu
        return cursor

    def fetch_all(self, sql, params=None):
        # Thực thi query
        cursor = self.execute_query(sql, params)

        try:
            # Lấy toàn bộ kết quả
            return cursor.fetchall()
        finally:
            # Đóng cursor, không đóng connection
            cursor.close()

    def fetch_batches(self, sql, batch_size=10000, params=None):
        # Thực thi query
        cursor = self.execute_query(sql, params)

        try:
            # Lấy dữ liệu theo từng batch
            while True:
                rows = cursor.fetchmany(batch_size)

                # Hết dữ liệu thì dừng
                if not rows:
                    break

                yield rows

        finally:
            # Đóng cursor sau khi đọc xong
            cursor.close()

    def execute(self, sql, params=None):
        # Lấy connection
        connection = self.connect()

        # Tạo cursor
        cursor = connection.cursor()

        try:
            # Thực thi INSERT, UPDATE hoặc DELETE
            cursor.execute(sql, params or {})

            # Xác nhận transaction
            connection.commit()

            return cursor.rowcount

        except Exception:
            # Nếu lỗi thì rollback transaction
            connection.rollback()
            raise

        finally:
            # Đóng cursor, giữ connection
            cursor.close()

    def close(self):
        # Đóng connection khi ETL kết t
