from datetime import datetime, timezone
from faker import Faker
import time
from configs.db import DatabaseConnection
import random


class backend_server:
    def __init__(
        self,
        host="localhost",
        port=5435,
        user="postgres",
        password="postgres",
        dbname="walletDB",
    ):
        self.config = {
            "host": host,
            "port": port,
            "user": user,
            "password": password,
            "dbname": dbname,
        }
        self.conn = None

    def _generate_user_details(self):
        faker = Faker()
        first_name = faker.first_name()
        last_name = faker.last_name()
        address = f"{faker.street_address()}, {faker.city()}"
        email = faker.email()
        account_amount = round(random.uniform(50, 200000), random.randint(1, 3))
        currency = random.choice(["USD", "EGP", "EUR"])
        account_type = random.choice(["Current", "Savings", "Certificate"])
        risk_tier = random.choice(["Low", "Medium", "High"])
        return [
            first_name,
            last_name,
            address,
            email,
            account_amount,
            currency,
            account_type,
            risk_tier,
        ]

    def generate_users(self, users_number: int = -1):
        with DatabaseConnection(**self.config) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                        SELECT user_id FROM users;
                        """)
                users_id = cur.fetchall()
                users_id = set(int(row[0]) for row in users_id)
                print("========== Start Generate Users ==========")
                while users_number != 0:
                    user_id = random.randint(1, 100)
                    if user_id not in users_id:
                        print("Start generation for insertion")
                        (
                            first_name,
                            last_name,
                            address,
                            email,
                            account_amount,
                            currency,
                            account_type,
                            risk_tier,
                        ) = self._generate_user_details()
                        cur.execute(
                            """INSERT INTO users (user_id, first_name, last_name, address, email, account_amount, account_currency, account_type, risk_tier)
                                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                            (
                                str(user_id),
                                first_name,
                                last_name,
                                address,
                                email,
                                account_amount,
                                currency,
                                account_type,
                                risk_tier,
                            ),
                        )
                        conn.commit()
                        # this row to not make the query of select the users more and more:
                        users_id.add(user_id)
                        print(f"Inserted user with ID: {user_id}")
                    else:
                        print(f"Start updating record for id: {user_id}")
                        cur.execute(
                            """SELECT risk_tier FROM users WHERE user_id = %s""",
                            (str(user_id),),
                        )
                        current_risk_tier = cur.fetchone()[0]
                        new_risk_tier = random.choice(["Low", "Medium", "High"])
                        while new_risk_tier == current_risk_tier:
                            new_risk_tier = random.choice(["Low", "Medium", "High"])
                        updated_at = (
                            datetime.now(timezone.utc)
                            .isoformat()
                            .replace("+00:00", "Z")
                        )
                        cur.execute(
                            """UPDATE users SET risk_tier = %s, account_updated_at=%s WHERE user_id = %s""",
                            (new_risk_tier, updated_at, str(user_id)),
                        )
                        conn.commit()
                        print(
                            f"Updated user with ID: {user_id} to new risk tier: {new_risk_tier}"
                        )

                    if users_number > 0:
                        users_number -= 1
                    time.sleep(2)

        print("========== Finished Generate Users ==========")

    def generate_transactions(self, trans_number: int = -1):
        with DatabaseConnection(**self.config) as conn:
            with conn.cursor() as cur:

                cur.execute("""
                SELECT user_id FROM users;
                """)
                users_id = cur.fetchall()
                users_id = [int(row[0]) for row in users_id]

                if not users_id:
                    print("No users availability to create transaction")
                    return

                print("========== Start Generate Transactions ==========")
                while trans_number != 0:
                    sender, receiver = random.sample(users_id, 2)
                    amount = round(random.uniform(1000, 10000), random.randint(1, 3))
                    currency = random.choice(["USD", "EGP", "EUR"])
                    transaction_region = random.choice(
                        ["North America", "Europe", "Asia", "Africa"]
                    )
                    # transaction_id = f"TXN{random.randint(100000, 999999)}"
                    status = "PENDING"
                    status_dec = "transaction under review"
                    # check  if the sender has enough balance to make the transaction, if not we will skip this transaction and try another one:
                    cur.execute(
                        """SELECT account_amount FROM users WHERE user_id = %s""",
                        (str(sender),),
                    )
                    sender_balance = cur.fetchone()[0]

                    if sender_balance < amount:
                        print(f"Sender {sender} does not have enough balance.")
                        status = "FAILED"
                        status_dec = "Sender balance not enough"

                    # Insert transaction record
                    cur.execute(
                        """INSERT INTO transactions (transaction_region, user_trans_send, user_trans_recieve, amount, currency, status,status_description)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                        (
                            transaction_region,
                            str(sender),
                            str(receiver),
                            amount,
                            currency,
                            status,
                            status_dec,
                        ),
                    )
                    # Update sender and receiver balances
                    # cur.execute(
                    #     """UPDATE users SET account_amount = account_amount - %s WHERE user_id = %s""",
                    #     (amount, str(sender)),
                    # )
                    # cur.execute(
                    #     """UPDATE users SET account_amount = account_amount + %s WHERE user_id = %s""",
                    #     (amount, str(receiver)),
                    # )
                    # conn.commit()
                    print(
                        f"Generated transaction from user {sender} to user {receiver} for amount {amount} {currency} with status {status} because {status_dec}"
                    )
                    if trans_number > 0:
                        trans_number -= 1
        print("========== Finished Generate Transactions ==========")

    def run_simulation(self):
        print("========== Starting Digital Wallet CDC Simulation ==========")
        print("Press Ctrl+C to stop the server.")

        while True:
            # probability value
            p = random.randint(1, 100)

            if p <= 30:
                self.generate_users(users_number=1)
            else:
                self.generate_transactions(trans_number=1)

            time.sleep(2)


if __name__ == "__main__":
    config = {
        "host": "localhost",
        "port": 5435,
        "user": "postgres",
        "password": "postgres",
        "dbname": "walletDB",
    }
    server = backend_server(**config)
    server.run_simulation()
    # server.generate_users(30)
