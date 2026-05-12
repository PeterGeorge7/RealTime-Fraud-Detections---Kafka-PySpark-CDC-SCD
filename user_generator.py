import random
from time import sleep
import psycopg2
from faker import Faker
import pandas as pd
from db import DatabaseConnection

config = {
    "host": "localhost",
    "port": "5435",
    "user": "postgres",
    "password": "postgres",
    "dbname": "walletDB",
}


# config = "host=localhost port=5435 user=postgres password=postgres dbname=walletDB"

# faker = Faker()
# users_id = pd.read_csv(filepath_or_buffer="dataset/users_id_sql.csv")[
#     "user_id"
# ].tolist()
# try:
#     with DatabaseConnection(**config) as conn:
#         with conn.cursor() as cur:
#             tries = 5
#             while tries > 0:
#                 user_id = random.randint(1, 50)
#                 if user_id not in users_id:
#                     print("Start generation for insertion")
#                     # Insert new record
#                     first_name = faker.first_name()
#                     last_name = faker.last_name()
#                     address = f"{faker.street_address()}, {faker.city()}"
#                     email = faker.email()
#                     account_amount = round(
#                         random.uniform(50, 200000), random.randint(1, 3)
#                     )
#                     currency = random.choice(["USD", "EGP", "EUR"])
#                     account_type = random.choice(["Current", "Savings", "Certificate"])
#                     risk_tier = random.choice(["Low", "Medium", "High"])

#                     cur.execute(
#                         """INSERT INTO users (user_id, first_name, last_name, address, email, account_amount, account_currency, account_type, risk_tier)
#                         VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
#                         (
#                             user_id,
#                             first_name,
#                             last_name,
#                             address,
#                             email,
#                             account_amount,
#                             currency,
#                             account_type,
#                             risk_tier,
#                         ),
#                     )
#                     conn.commit()
#                     print(f"Inserted user with ID: {user_id}")
#                     users_id.append(user_id)
#                 else:
#                     # will make change on risk_tier
#                     # get the value of risk tier of the user id to check for it and then update it
#                     print(f"Start updating record for id: {user_id}")
#                     cur.execute(
#                         """SELECT risk_tier FROM users WHERE user_id = %s""",
#                         (str(user_id),),
#                     )
#                     current_risk_tier = cur.fetchone()[0]
#                     new_risk_tier = random.choice(["Low", "Medium", "High"])
#                     while new_risk_tier == current_risk_tier:
#                         new_risk_tier = random.choice(["Low", "Medium", "High"])
#                     cur.execute(
#                         """UPDATE users SET risk_tier = %s WHERE user_id = %s""",
#                         (new_risk_tier, str(user_id)),
#                     )
#                     conn.commit()
#                     print(
#                         f"Updated user with ID: {user_id} to new risk tier: {new_risk_tier}"
#                     )
#                 tries -= 1
#                 sleep(2)
# except Exception as e:
#     print(f"Connection failed: {e}")
# finally:
#     pd.DataFrame(users_id, columns=["user_id"]).to_csv(
#         "dataset/users_id_sql.csv", index=False
#     )


try:
    with DatabaseConnection(**config) as conn:
        with conn.cursor() as cur:
            cur.execute("""
                        SELECT user_id FROM users;
                        """)
            users_id = cur.fetchall()
            # df = pd.DataFrame(users_id, columns=["users_id"])
            # df["users_id"] = df["users_id"].astype(int)
            # df.loc[len(df)] = [150]
            # # print(len(df["users_id"]))
            # print(len(df[df["users_id"] == 150]) == 0)

            users_id = set(int(row[0]) for row in users_id)
            users_id.add(1500)
            print(1500 in users_id)
except Exception as e:
    print(f"Connection failed: {e}")
