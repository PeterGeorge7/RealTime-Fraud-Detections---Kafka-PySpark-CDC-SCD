CREATE TABLE
    users (
        user_id VARCHAR(20) PRIMARY KEY,
        first_name VARCHAR(40) NOT NULL,
        last_name VARCHAR(40),
        address VARCHAR NOT NULL,
        email VARCHAR(40),
        account_amount NUMERIC(16, 4) NOT NULL,
        account_currency CHAR(3) NOT NULL,
        account_type VARCHAR(20),
        risk_tier VARCHAR(20),
        account_created_at TIMESTAMPTZ NOT NULL DEFAULT now (),
        account_updated_at TIMESTAMPTZ
    );


CREATE TABLE
    transactions (
        transaction_id SERIAL,
        transaction_date TIMESTAMPTZ NOT NULL DEFAULT now (),
        transaction_up_date TIMESTAMPTZ,
        transaction_region VARCHAR NOT NULL,
        user_trans_send VARCHAR(20) REFERENCES users (user_id),
        user_trans_recieve VARCHAR(20) REFERENCES users (user_id),
        amount NUMERIC(16, 4) NOT NULL,
        currency CHAR(3) NOT NULL,
        status VARCHAR(15) DEFAULT 'PENDING',
        status_description VARCHAR
    );