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
        self.config = {
            "host": host,
            "port": port,
            "user": user,
            "password": password,
            "dbname": dbname,
        }
        self.conn = None

    def __enter__(self):
        # establish connection:
        try:
            self.conn = pg.connect(**self.config)
            return self.conn

        except OperationalError as e:
            print(f"Error connectiong DB: {e}")
            raise
        except KeyboardInterrupt as k:
            print("Keyboard Interrupt happend.")

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.conn:
            if exc_type is None:
                self.conn.commit()
            else:
                self.conn.rollback()

        self.conn.close()
        print("Database connection closed")
