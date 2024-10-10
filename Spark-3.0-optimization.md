# 1. Adaptive Query Execution (AQE)
Adaptive Query Execution (AQE) dynamically optimizes Spark SQL query plans during runtime based on real-time statistics. This helps to improve performance, reduce shuffling, and adjust join strategies.

spark.sql.adaptive.enabled: Enables AQE for dynamic query optimization.
Default: false (in Spark 3.0), true (from Spark 3.2 onward)
python
Copy code
spark.conf.set("spark.sql.adaptive.enabled", "true")
Key Features of AQE:

Dynamic Partition Coalescing: Coalesces small shuffle partitions into fewer, larger partitions to avoid overhead.

spark.sql.adaptive.coalescePartitions.enabled: Enables coalescing shuffle partitions.
python
Copy code
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
Join Strategy Adaptation: Dynamically switches join strategies (e.g., from sort-merge join to broadcast join) based on the size of the data at runtime.

spark.sql.adaptive.join.enabled: Enables adaptive join strategies.
python
Copy code
spark.conf.set("spark.sql.adaptive.join.enabled", "true")
Skew Join Handling: Detects and mitigates data skew by splitting large partitions into smaller ones.

spark.sql.adaptive.skewJoin.enabled: Enables skew join handling.
python
Copy code
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
# 2. Dynamic Partition Pruning
Dynamic Partition Pruning allows Spark to automatically filter out irrelevant partitions early in the query execution phase. This is especially useful in joins and queries involving partitioned tables.

spark.sql.dynamicPartitionPruning.enabled: Enables dynamic partition pruning.
Default: true
python
Copy code
spark.conf.set("spark.sql.dynamicPartitionPruning.enabled", "true")
Use Case: When a query joins a large fact table with a smaller dimension table, Spark can prune partitions of the fact table using the join keys from the smaller table, avoiding scanning unnecessary partitions.

# 3. Improved Join Algorithms
Spark 3.0+ includes several improvements to join algorithms to make join processing more efficient:

Broadcast Nested Loop Join (BNLJ): Automatically used for cross joins or when joining very small datasets.

spark.sql.join.preferSortMergeJoin: Whether to prefer sort-merge join over broadcast join.
Default: true
python
Copy code
spark.conf.set("spark.sql.join.preferSortMergeJoin", "false")
Broadcast Hash Join: Dynamically chooses broadcast join if one of the tables is small enough.

spark.sql.autoBroadcastJoinThreshold: Controls the size threshold for automatically broadcasting a table. Set in bytes, with a default of 10MB.
python
Copy code
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "20MB")
# 4. Enhanced Shuffle and Aggregation Optimizations
Shuffle Partition Coalescing: Reduces the number of shuffle partitions when there are too many small partitions. This improves efficiency by reducing the overhead of shuffling.

spark.sql.adaptive.coalescePartitions.minPartitionSize: Minimum size of a coalesced partition after shuffle.
python
Copy code
spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", "64MB")
Optimized Aggregations: Spark 3.0+ introduces optimizations for handling aggregation queries, including partial aggregations that reduce data size before shuffling.

spark.sql.aggregate.fallBackToSortBased: Whether to fallback to sort-based aggregation when hash aggregation cannot be applied.
Default: true
python
Copy code
spark.conf.set("spark.sql.aggregate.fallBackToSortBased", "true")
# 5. Serialization and Compression Improvements
Kryo Serialization: A faster and more efficient serialization format that should be used instead of the default Java serialization.

spark.serializer: Set to KryoSerializer for better performance.
python
Copy code
spark.conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
Compression: Use compression to optimize I/O performance for data stored in memory or written to disk.

spark.sql.parquet.compression.codec: Sets the Parquet compression codec (e.g., snappy, gzip, zstd).
python
Copy code
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")
Columnar Compression: Apache Arrow-based optimization for in-memory columnar data.

spark.sql.execution.arrow.pyspark.enabled: Enables Arrow optimizations.
python
Copy code
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
6. Pushdown Optimizations
Pushdown optimizations in Spark 3.0 allow for better handling of filters, projections, and predicates when reading from various data sources, reducing the amount of data loaded into memory.

Parquet Pushdown: Enables Parquet filter pushdown.

spark.sql.parquet.filterPushdown: Improves performance by applying filters at the file level.
python
Copy code
spark.conf.set("spark.sql.parquet.filterPushdown", "true")
ORC Pushdown: Enables ORC filter pushdown.

spark.sql.orc.filterPushdown: Enables predicate pushdown for ORC files.
python
Copy code
spark.conf.set("spark.sql.orc.filterPushdown", "true")
# 7. Cache and Data Locality
Caching frequently used DataFrames can help avoid redundant computations.

In-Memory Caching: Store intermediate results in memory using cache.

python
Copy code
df.cache()
Data Locality: Spark tries to schedule tasks on nodes where the data is already located, reducing network I/O.

spark.locality.wait: Controls the delay for waiting for data locality.
python
Copy code
spark.conf.set("spark.locality.wait", "3s")
# 8. SQL Query Optimizer (Catalyst Improvements)
Catalyst, the query optimizer in Spark SQL, has been improved in Spark 3.0+ with more efficient optimizations, including query rewriting, plan caching, and subquery optimization.

Subquery Reuse: If a subquery is repeated in multiple places, Spark will automatically reuse the result.
spark.sql.subquery.reuse.enabled: Enables subquery reuse optimization.
python
Copy code
spark.conf.set("spark.sql.subquery.reuse.enabled", "true")
# 9. Performance Debugging and Monitoring
Spark 3.0+ enhances performance monitoring and debugging capabilities, making it easier to tune and debug Spark applications.

Event Logs: Enables detailed logging of Spark events for better performance tuning and troubleshooting.

spark.eventLog.enabled: Enables event logging for Spark applications.
python
Copy code
spark.conf.set("spark.eventLog.enabled", "true")
SQL Metrics: Enhanced SQL execution metrics in the Spark UI provide insights into query performance and potential bottlenecks.

# 10. Other General Performance Improvements
Whole-Stage Code Generation: Improves query execution speed by generating optimized JVM bytecode.

spark.sql.codegen.wholeStage: Enables/disables whole-stage code generation.
python
Copy code
spark.conf.set("spark.sql.codegen.wholeStage", "true")
Vectorized Query Execution: Spark supports vectorized execution for Parquet and ORC, which allows processing multiple rows at once, reducing CPU overhead.

spark.sql.parquet.enableVectorizedReader: Enables vectorized Parquet reader.
python
Copy code
`spark.conf.set("spark.sql.parquet.enableVectorizedReader", "true")`
Delta Lake Optimizations (for Delta tables):

`spark.databricks.delta.optimizeWrite: Automatically optimizes the number of files written out during commits.`

python
Copy code
`spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")`
`spark.databricks.delta.autoCompact: Automatically compacts small files during writes.`

python
Copy code
`spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")`