# 1. Job
A job in Spark is the highest-level unit of computation. It represents a single action (e.g., count(), saveAsTextFile(), collect(), reduce()) that triggers execution. When an action is called on an RDD or DataFrame/Dataset, Spark creates a job that consists of a series of transformations that must be computed to produce the final result.

Characteristics:
Each action (like collect(), count(), or save()) in your Spark program triggers a separate job.
Jobs are divided into stages based on data dependencies and shuffle boundaries.
Stages within a job may execute in parallel or sequentially, depending on the data lineage (DAG - Directed Acyclic Graph).
Example:

`df.count()  # This triggers a job`

`df.collect()  # This triggers another job`

# 2. Stage
A stage in Spark is a set of tasks that can be executed together without requiring any data to be shuffled across the network. Each stage corresponds to a series of transformations (e.g., map, filter, flatMap) that can be processed as a pipeline of operations on each partition of the data.

Characteristics:

Stages are divided based on shuffle operations. When Spark needs to redistribute data across the cluster (for example, after a reduceByKey or a join), it starts a new stage.
Stages are executed sequentially when there are dependencies between them (e.g., when one stage needs output from another).
Each stage consists of tasks that are executed on different partitions of the data.
A stage corresponds to a set of transformations that do not require a shuffle (i.e., tasks in a stage can be executed in parallel).
Types of Stages:

ShuffleMapStage: Represents stages that involve shuffling data.
ResultStage: Represents the final stage that computes the result (e.g., for count(), collect()).
Example: If you perform an action that requires grouping the data, like groupByKey(), Spark breaks the computation into multiple stages. The first stage reads the data and groups it by key (this requires a shuffle), and the second stage performs the aggregation.

# 3. Task
A task is the smallest unit of work in Spark. It represents an execution of a series of transformations (like map(), filter(), etc.) on a single partition of the data. Each stage is divided into multiple tasks, where each task operates on a specific partition of the data.

Characteristics:

Each task is executed on a single partition of the data.
Tasks within a stage can be executed in parallel across the cluster.
Tasks do not share state with each other, and each task runs independently of the others.
The number of tasks corresponds to the number of partitions in the RDD/DataFrame being processed.
Example: If an RDD has 100 partitions, and a map() transformation is applied, Spark will create 100 tasks (one per partition), each performing the map() transformation.

How They Relate to Each Other:
A job consists of multiple stages.
When you trigger an action in Spark (like collect() or save()), Spark creates a job.
Each stage in the job is a collection of tasks.
Stages are divided at shuffle boundaries, and each stage is composed of tasks that operate on individual partitions.
Tasks are the actual units of work that get executed on the cluster.
Each task processes a single partition of the data, and tasks within the same stage can be executed in parallel across multiple nodes.
Example:
Let’s consider an example to demonstrate the relationship between job, stage, and task.

python
Copy code

```rdd = sc.textFile("hdfs://path/to/file.txt")  # Load a text file from HDFS (100 partitions)```

```# Define transformations```
```rdd1 = rdd.map(lambda x: x.split(" "))  # Split each line into words```
```rdd2 = rdd1.filter(lambda x: len(x) > 2)  # Filter words with length > 2```
```rdd3 = rdd2.reduceByKey(lambda a, b: a + b)  # Count occurrences of each word (requires shuffle)```

```# Trigger action```
```result = rdd3.collect()  # Trigger the action that starts the execution```

Job: The action collect() triggers one job.
Stages:
Stage 1: The transformations up to the map() and filter() will be executed in the first stage because no shuffling is needed.
Stage 2: The reduceByKey() will be executed in the second stage because it requires a shuffle.
Tasks:
Stage 1 tasks: Spark will create tasks to process each partition for the map() and filter() operations (100 tasks if the file has 100 partitions).
Stage 2 tasks: After the shuffle, Spark will create tasks to process each partition for the reduceByKey() (again, 100 tasks if there are 100 partitions).

