import psycopg2 as pg
from psycopg2 import OperationalError


class DatabaseConnection:
    def __init__(
        self,
        host="localhost",
        port=5435,
        user="postgres",
        password="postgres",
        dbname="walletDB",
    ):
        # self.config = (
        #     f"host={host} port={port} user={user} password={password} dbname={dbname}"
        # )
        self._config = {
            "host": host,
            "port": port,
            "user": user,
            "password": password,
            "dbname": dbname,
        }
        self._conn = None

    def __enter__(self):
        # establish connection:
        try:
            self._conn = pg.connect(**self._config)
            return self._conn

        except OperationalError as e:
            print(f"Error connectiong DB: {e}")
            raise
        except KeyboardInterrupt as k:
            print("Keyboard Interrupt happend.")

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._conn:
            if exc_type is None:
                self._conn.commit()
            else:
                self._conn.rollback()

        self._conn.close()
        print("Database connection closed")
