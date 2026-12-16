import oracledb


class OracleConnection:

    def __init__(self, host, port, service_name, username, password):
        self.host = host
        self.port = port
        self.service_name = service_name
        self.username = username
        self.password = password
        self.connection = None

    def connect(self):

        dsn = oracledb.makedsn(
            self.host,
            self.port,
            service_name=self.service_name
        )

        self.connection = oracledb.connect(
            user=self.username,
            password=self.password,
            dsn=dsn
        )

        return self.connection

    def close(self):

        if self.connection is not None:
            self.connection.close()
            self.connection = None
