from cassandra.concurrent import execute_concurrent_with_args
import time
import random
import csv
from cassandra.cluster import Cluster
from cassandra.policies import WhiteListRoundRobinPolicy
from cassandra import ConsistencyLevel

# Connect to Cassandra
cluster = Cluster(
    ['127.0.0.1'],
    port=9042,
    load_balancing_policy=WhiteListRoundRobinPolicy(
        ['127.0.0.1']
    )
)

session = cluster.connect()

# Experiment settings
DATASET_SIZES = [1000, 10000, 100000]
KEYSPACES = ["experiment_rf1", "experiment_rf3"]
READ_COUNT = 1000
results = []

random.seed(42)

try:
    for size in DATASET_SIZES:

        # Generate identical data for both keyspaces
        data = [
            (f"category_{i % 100}", i,
             round(random.uniform(1, 1000), 2))
            for i in range(size)
        ]

        read_samples = random.sample(data, READ_COUNT)

        for keyspace in KEYSPACES:

            print("\n" + "=" * 50)
            print("Keyspace:", keyspace)
            print("Dataset size:", size)
            print("=" * 50)

            # Clear previous experiment data
            session.execute(
                f"TRUNCATE {keyspace}.records"
            )

            insert_query = session.prepare(
                f"INSERT INTO {keyspace}.records "
                "(category, record_id, value) "
                "VALUES (?, ?, ?)"
            )

            select_query = session.prepare(
                f"SELECT * FROM {keyspace}.records "
                "WHERE category = ? AND record_id = ?"
            )

            insert_query.consistency_level = ConsistencyLevel.ONE
            select_query.consistency_level = ConsistencyLevel.ONE

            # WRITE BENCHMARK
            print("Inserting records...")

            start = time.perf_counter()

            execute_concurrent_with_args(
                session,
                insert_query,
                data,
                concurrency=100,
                raise_on_first_error=True
            )

            write_time = time.perf_counter() - start
            write_throughput = size / write_time
            write_latency = None

            # READ BENCHMARK
            print("Reading records...")

            start = time.perf_counter()

            for category, record_id, value in read_samples:
                row = session.execute(
                    select_query,
                    (category, record_id)
                ).one()

                if row is None:
                    raise RuntimeError("Record not found")

            read_time = time.perf_counter() - start
            read_throughput = READ_COUNT / read_time
            read_latency = (read_time / READ_COUNT) * 1000

            # Display results
            print(f"Write time: {write_time:.4f} seconds")
            print("Write latency: Not measured in concurrent mode")
            print(f"Write throughput: {write_throughput:.2f} records/sec")

            print(f"Read time: {read_time:.4f} seconds")
            print(f"Read latency: {read_latency:.4f} ms")
            print(f"Read throughput: {read_throughput:.2f} records/sec")

            results.append([
                keyspace,
                size,
                READ_COUNT,
                write_time,
                write_latency,
                write_throughput,
                read_time,
                read_latency,
                read_throughput
            ])

    # Save results to CSV
    with open("benchmark_results.csv", "w", newline="") as file:
        writer = csv.writer(file)

        writer.writerow([
            "Keyspace",
            "Dataset_Size",
            "Read_Count",
            "Write_Time_Seconds",
            "Write_Latency_ms",
            "Write_Throughput",
            "Read_Time_Seconds",
            "Read_Latency_ms",
            "Read_Throughput"
        ])

        writer.writerows(results)

    print("\nBenchmark completed successfully!")
    print("Results saved to benchmark_results.csv")

finally:
    cluster.shutdown()
