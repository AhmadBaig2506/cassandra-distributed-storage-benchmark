
import time
import random
import csv
import statistics

from cassandra.cluster import Cluster
from cassandra.policies import WhiteListRoundRobinPolicy
from cassandra.concurrent import execute_concurrent_with_args
from cassandra import ConsistencyLevel

cluster = Cluster(
    ["127.0.0.1"],
    port=9042,
    load_balancing_policy=WhiteListRoundRobinPolicy(
        ["127.0.0.1"]
    )
)

session = cluster.connect()

RECORD_COUNT = 100000
READ_COUNT = 10000
CONCURRENCY = 100
TRIALS = 3

designs = [
    ("low_cardinality", 5),
    ("medium_cardinality", 100),
    ("high_cardinality", 10000)
]

random.seed(42)

# Identical values for every table
values = [
    round(random.uniform(1, 1000), 2)
    for _ in range(RECORD_COUNT)
]

samples = random.sample(
    range(RECORD_COUNT),
    READ_COUNT
)

results = []

try:
    for trial in range(1, TRIALS + 1):

        # Rotate test order to reduce order bias
        order = designs[trial - 1:] + designs[:trial - 1]

        for table, partitions in order:

            print("\n" + "=" * 50)
            print("Trial:", trial)
            print("Design:", table)
            print("Partitions:", partitions)
            print("Rows per partition:",
                  RECORD_COUNT // partitions)
            print("=" * 50)

            full_table = f"partition_experiment.{table}"

            session.execute(f"TRUNCATE {full_table}")

            data = [
                (i % partitions, i, values[i])
                for i in range(RECORD_COUNT)
            ]

            insert_query = session.prepare(
                f"INSERT INTO {full_table} "
                "(partition_id, record_id, value) "
                "VALUES (?, ?, ?)"
            )

            select_query = session.prepare(
                f"SELECT * FROM {full_table} "
                "WHERE partition_id = ? "
                "AND record_id = ?"
            )

            insert_query.consistency_level = (
                ConsistencyLevel.ONE
            )

            select_query.consistency_level = (
                ConsistencyLevel.ONE
            )

            # WRITE BENCHMARK
            print("Writing records...")

            start = time.perf_counter()

            execute_concurrent_with_args(
                session,
                insert_query,
                data,
                concurrency=CONCURRENCY,
                raise_on_first_error=True
            )

            write_time = time.perf_counter() - start
            write_throughput = RECORD_COUNT / write_time

            # CONCURRENT READ BENCHMARK
            print("Reading records...")

            read_args = [
                (i % partitions, i)
                for i in samples
            ]

            start = time.perf_counter()

            read_results = execute_concurrent_with_args(
                session,
                select_query,
                read_args,
                concurrency=CONCURRENCY,
                raise_on_first_error=True
            )

            read_time = time.perf_counter() - start

            for (_, rows), record_id in zip(
                read_results, samples
            ):
                row = rows.one()

                if row is None or row.value != values[record_id]:
                    raise RuntimeError("Incorrect or missing record")

            read_throughput = READ_COUNT / read_time

            # INDIVIDUAL READ LATENCY
            print("Measuring individual read latency...")

            latencies = []

            for i in samples[:500]:

                start = time.perf_counter()

                row = session.execute(
                    select_query,
                    (i % partitions, i)
                ).one()

                elapsed = (
                    time.perf_counter() - start
                ) * 1000

                if row is None:
                    raise RuntimeError("Missing record")

                latencies.append(elapsed)

            avg_latency = statistics.mean(latencies)

            p95_latency = statistics.quantiles(
                latencies,
                n=100,
                method="inclusive"
            )[94]

            print(f"Write time: {write_time:.4f} sec")
            print(f"Write throughput: {write_throughput:.2f} rec/sec")
            print(f"Read time: {read_time:.4f} sec")
            print(f"Read throughput: {read_throughput:.2f} rec/sec")
            print(f"Average read latency: {avg_latency:.4f} ms")
            print(f"P95 read latency: {p95_latency:.4f} ms")

            results.append([
                trial,
                table,
                partitions,
                RECORD_COUNT // partitions,
                RECORD_COUNT,
                write_time,
                write_throughput,
                read_time,
                read_throughput,
                avg_latency,
                p95_latency
            ])

            # Save after every completed experiment
            with open(
                "partition_results.csv",
                "w",
                newline=""
            ) as file:

                writer = csv.writer(file)

                writer.writerow([
                    "Trial",
                    "Design",
                    "Partitions",
                    "Rows_Per_Partition",
                    "Total_Records",
                    "Write_Time_Seconds",
                    "Write_Throughput",
                    "Read_Time_Seconds",
                    "Read_Throughput",
                    "Average_Read_Latency_ms",
                    "P95_Read_Latency_ms"
                ])

                writer.writerows(results)

    print("\n" + "=" * 50)
    print("AVERAGE RESULTS ACROSS ALL TRIALS")
    print("=" * 50)

    for table, partitions in designs:

        rows = [r for r in results if r[1] == table]

        print("\nDesign:", table)

        print("Average write throughput:",
              round(statistics.mean(r[6] for r in rows), 2))

        print("Average read throughput:",
              round(statistics.mean(r[8] for r in rows), 2))

        print("Average read latency:",
              round(statistics.mean(r[9] for r in rows), 4))

    print("\nResults saved to partition_results.csv")

finally:
    cluster.shutdown()
