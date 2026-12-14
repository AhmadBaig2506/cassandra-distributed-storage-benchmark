import csv
import time
import random
import math
import argparse
import statistics

from itertools import islice
from cassandra.cluster import Cluster
from cassandra.policies import WhiteListRoundRobinPolicy
from cassandra.concurrent import execute_concurrent_with_args
from cassandra import ConsistencyLevel

parser = argparse.ArgumentParser()
parser.add_argument(
    "--file",
    default="data/archive/2019-Oct.csv"
)
parser.add_argument("--limit", type=int, default=1000000)
args = parser.parse_args()

QUERY_COUNT = 10000
LATENCY_COUNT = 500
CONCURRENCY = 100
TRIALS = 3
WARMUP_COUNT = 100

# Collect customer IDs from the imported dataset
print("Loading customer IDs...")

user_ids = set()

with open(
    args.file,
    "r",
    encoding="utf-8-sig",
    newline=""
) as file:

    reader = csv.DictReader(file)

    for row in islice(reader, args.limit):
        try:
            user_ids.add(int(row["user_id"]))
        except (ValueError, TypeError):
            continue

if not user_ids:
    raise RuntimeError("No valid customer IDs found")

print("Unique customers:", len(user_ids))

rng = random.Random(42)

samples = rng.sample(
    sorted(user_ids),
    min(QUERY_COUNT, len(user_ids))
)

parameters = [(user_id,) for user_id in samples]

cluster = Cluster(
    ["127.0.0.1"],
    port=9042,
    load_balancing_policy=WhiteListRoundRobinPolicy(
        ["127.0.0.1"]
    )
)

session = cluster.connect()

configurations = [
    ("ecommerce_rf1", "ONE", ConsistencyLevel.ONE),
    ("ecommerce_rf3", "ONE", ConsistencyLevel.ONE),
    ("ecommerce_rf3", "QUORUM", ConsistencyLevel.QUORUM),
    ("ecommerce_rf3", "ALL", ConsistencyLevel.ALL)
]

results = []

try:
    for trial in range(1, TRIALS + 1):

        # Rotate execution order between trials
        offset = (trial - 1) % len(configurations)

        order = (
            configurations[offset:]
            + configurations[:offset]
        )

        for keyspace, consistency_name, consistency in order:

            print("\n" + "=" * 60)
            print("Trial:", trial)
            print("Keyspace:", keyspace)
            print("Consistency:", consistency_name)
            print("=" * 60)

            query = session.prepare(
                "SELECT event_time, event_type, "
                "product_id, brand, price "
                f"FROM {keyspace}.events "
                "WHERE user_id = ? LIMIT 10"
            )

            query.consistency_level = consistency

            # Warm-up queries, excluded from measurements
            execute_concurrent_with_args(
                session,
                query,
                parameters[:WARMUP_COUNT],
                concurrency=CONCURRENCY,
                raise_on_first_error=True
            )

            # Concurrent read throughput benchmark
            print("Running concurrent read benchmark...")

            start = time.perf_counter()

            responses = execute_concurrent_with_args(
                session,
                query,
                parameters,
                concurrency=CONCURRENCY,
                raise_on_first_error=False
            )

            successful = 0
            failed = 0
            missing = 0
            returned_events = 0

            for success, response in responses:

                if success:
                    rows = list(response)

                    if rows:
                        successful += 1
                        returned_events += len(rows)
                    else:
                        missing += 1
                else:
                    failed += 1

            total_time = time.perf_counter() - start

            throughput = successful / total_time

            success_rate = (
                successful / len(parameters) * 100
            )

            # Sequential individual latency benchmark
            print("Measuring individual query latency...")

            latencies = []

            latency_parameters = parameters[:LATENCY_COUNT]

            for parameter in latency_parameters:

                start = time.perf_counter()

                try:
                    rows = list(
                        session.execute(query, parameter)
                    )

                    elapsed = (
                        time.perf_counter() - start
                    ) * 1000

                    if rows:
                        latencies.append(elapsed)

                except Exception:
                    continue

            avg_latency = (
                statistics.mean(latencies)
                if latencies else None
            )

            p95_latency = (
                sorted(latencies)[
                    math.ceil(len(latencies) * 0.95) - 1
                ]
                if latencies else None
            )

            print("Total queries:", len(parameters))
            print("Successful queries:", successful)
            print("Failed queries:", failed)
            print("Missing customers:", missing)
            print("Returned events:", returned_events)
            print(f"Success rate: {success_rate:.2f}%")
            print(f"Total read time: {total_time:.4f} sec")
            print(f"Read throughput: {throughput:.2f} queries/sec")

            if avg_latency is not None:
                print(f"Average latency: {avg_latency:.4f} ms")
                print(f"P95 latency: {p95_latency:.4f} ms")

            results.append({
                "Trial": trial,
                "Keyspace": keyspace,
                "Consistency": consistency_name,
                "Total_Queries": len(parameters),
                "Concurrency": CONCURRENCY,
                "Successful": successful,
                "Failed": failed,
                "Missing": missing,
                "Returned_Events": returned_events,
                "Success_Rate_Percent": success_rate,
                "Total_Time_Seconds": total_time,
                "Read_Throughput": throughput,
                "Latency_Samples": len(latencies),
                "Average_Latency_ms": avg_latency,
                "P95_Latency_ms": p95_latency
            })

    filename = "ecommerce_read_results.csv"

    with open(filename, "w", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=results[0].keys()
        )
        writer.writeheader()
        writer.writerows(results)

    print("\n" + "=" * 60)
    print("AVERAGE RESULTS ACROSS ALL TRIALS")
    print("=" * 60)

    for keyspace, consistency_name, _ in configurations:

        group = [
            row for row in results
            if row["Keyspace"] == keyspace
            and row["Consistency"] == consistency_name
        ]

        print(f"\n{keyspace} - {consistency_name}")

        for metric in [
            "Read_Throughput",
            "Average_Latency_ms",
            "P95_Latency_ms",
            "Success_Rate_Percent"
        ]:

            values = [
                row[metric] for row in group
                if row[metric] is not None
            ]

            if values:
                print(
                    f"{metric}: "
                    f"{statistics.mean(values):.4f}"
                )

    print(f"\nResults saved to {filename}")

finally:
    cluster.shutdown()
