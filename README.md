# Real-Time CDC Fraud Detection & Financial Settlement Pipeline

A high-throughput, event-driven streaming architecture built with **PostgreSQL, Debezium, Apache Kafka, and PySpark**. This pipeline captures database transactions in real time via Change Data Capture (CDC), applies automated fraud rules, and updates account balances using vectorized, ACID-compliant bulk processing.

---

## 🏗️ System Architecture

[ PostgreSQL (OLTP) ]
│
│ (1. CDC Log Mining)
▼
[ Debezium Connector ]
│
│ (2. JSON Stream)
▼
[ Apache Kafka Topic ] ───> (cdc.public.transactions)
│
│ (3. Micro-batch Consumer)
▼
[ PySpark Streaming Engine ]
│ ├── Parse & Clean JSON
│ ├── Fraud Logic (Amount > 8000)
│ └── In-Memory Batch Sorting
│
│ (4. Vectorized Bulk Write via foreachBatch)
▼
[ PostgreSQL Database ]
├── UPDATE transactions (ACCEPTED / REJECTED)
└── UPDATE users (Atomic Balance Settlement)

---

## 🚀 Architectural Evolution: v1 vs. v2

The core challenge of this project was scaling database write operations without sacrificing financial integrity or introducing network latency.

| Feature / Metric                 | Phase 1 (Row-by-Row Baseline)                          | Phase 2 (Vectorized Bulk Execution)                     |
| :------------------------------- | :----------------------------------------------------- | :------------------------------------------------------ |
| **Execution Pattern**            | Iterative `cur.execute()` per record                   | Vectorized `execute_batch()` per mini-batch             |
| **Network Round-Trips**          | $N$ database calls for $N$ records (e.g., 1,000 trips) | **3 database calls** total per mini-batch               |
| **Database Connection Overhead** | Heavy lock contention & network wait time              | Minimal lock duration & optimized connection usage      |
| **Throughput Potential**         | ~50–100 transactions/sec                               | **1,000+ transactions/sec**                             |
| **ACID Integrity**               | Single-row commits or risky long transactions          | Single atomic batch transaction per PySpark micro-batch |

### Phase 1: Row-by-Row Baseline (The Bottleneck)

In the initial implementation, PySpark iterated over collected records within `foreachBatch` and executed individual `UPDATE` statements for every single row. While functionally correct, **90%+ of execution time was wasted on network latency** waiting for Postgres round-trip acknowledgments.

### Phase 2: Vectorized Bulk Execution (The Optimization)

In Phase 2, `update_postgres` was refactored into a high-performance memory-batched function:

1. PySpark collects micro-batch rows into local Python arrays in memory (`transaction_updates`, `sender_updates`, `reciever_updates`).
2. Data is sent to Postgres in **three vectorized payloads** using `psycopg2.extras.execute_batch`.
3. The database executes the updates in a single atomic transaction block (`conn.commit()`).

---

## ⚡ Key Engineering Tricks & System Design Patterns

### 1. Idempotent CDC Loop Prevention

Because the pipeline reads from Postgres (via Debezium) and writes back to Postgres, there is a risk of an infinite streaming loop.

- **Design Pattern**: PySpark enforces `.filter(sf.col("status") == "PENDING")`.
- **Result**: When Spark writes an `ACCEPTED` or `REJECTED` status back to Postgres, Debezium captures the change, but Spark safely ignores the update event because the status is no longer `PENDING`.

### 2. The "CDC Nudge" Reprocessing Trick

If the pipeline encounters an upstream failure and transactions remain stuck in `PENDING` status, you don't need to destroy Kafka offsets or rebuild state.

- **Trick**: Executing `UPDATE transactions SET status_description = 'Force Re-evaluation' WHERE status = 'PENDING';` in Postgres forces Debezium to publish a fresh CDC event to Kafka. Spark consumes it seamlessly as a new record and processes the batch.

---

## 🐛 Issues Fixed & Lessons Learned

### Issue 2: The Silent Checkpoint Trap (Swallowing Exceptions)

Symptom: Failed batches (e.g., string formatting errors) were printed in logs, but Spark continued to advance Kafka offsets. The failed transactions were skipped and lost permanently.

Root Cause: The try...except block caught database errors without re-throwing them. Spark assumed the Python function executed successfully and saved the checkpoint.

Fix: Added explicit raise e statements to force PySpark to fail safely. This preserves the Kafka checkpoint, allowing Spark to re-process failed offsets upon restart.

```Python
except Exception as e:
    print(f"Batch {batch_id} FAILED - General Error: {e}")
    raise e  # Forces Spark to crash and preserve checkpoint
```

## 🛠️ Tech Stack

- Stream Processing: Apache Spark (PySpark Structured Streaming)

- Message Broker: Apache Kafka

- Change Data Capture: Debezium PostgreSQL Connector

- Database: PostgreSQL

- Driver / Optimization: Python (psycopg2, execute_batch)

- Containerization: Docker & Docker Compose
