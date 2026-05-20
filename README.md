## 🏗️ Pipeline Evolution & System Architecture

This system was progressively optimized across three distinct engineering phases to handle extreme production transaction volumes:

### 🔹 Phase 1: Row-by-Row Real-Time Feedback Loop

- **Branch:** `v1/row-by-row`
- **Design:** Spark intercepts transactions from Kafka, executes conditional fraud evaluations, and targets the operational database using standard sequential loops.
- **Bottleneck Identified:** Found severe database connection locking and thread starvation under heavy load testing due to high network chatty loops.

### 🔹 Phase 2: Mass Processing Optimization (Bulk Updates)

- **Branch:** `v2/bulk-execution`
- **Design:** Re-engineered the streaming sink (`foreachBatch`) to leverage distributed memory allocation arrays and `psycopg2.extras.execute_batch`.
- **Result:** Reduced network chatter by over 95%, stabilizing primary operational database CPUs during high-volume micro-batches.

### 🔹 Phase 3: Enterprise-Grade Decoupled Architecture (Coming Next)

- **Branch:** `v3/decoupled-event-bus`
- **Design:** Completely isolated computing infrastructure from the production database by streaming outbound decisions back to dedicated Kafka topics...
