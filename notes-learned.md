1. Debezium needs the db **wal-level to be logical**.
   a. to make debezium sees the before and after we should make ALTER TABLE your_table_name **REPLICA IDENTITY FULL**;
2. learned the differnce between named volumes and bind mounts
3. deep dive into kafka container configurations.
4. money dont be stores in FLOAT or DOUBLE but the best practices is NUMERIC(precision, scale)
5. How to perserve TIMESTAMP in different timezones (need deep dive into it)
6. should change the replica identity to get the before payload in debezium and then restart container
7. improved from get_json_object 7 seperate time to get payload data into 3 lines with using schema
8. used the flattend way of debezium alter to the way of bigger json return file to save netwrok and storage
9. create and learn about spark checkpointing and how spark follows where it stoped for any crashes, This guarantees Exactly-Once Processing. Even if your database connection fails halfway through a batch and Spark crashes, it won't write the checkpoint for that batch. When it restarts, it will safely retry that exact batch.
