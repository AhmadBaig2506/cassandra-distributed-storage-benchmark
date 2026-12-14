
import time
import random
import csv
import argparse

from cassandra.cluster import Cluster
from cassandra.policies import WhiteListRoundRobinPolicy
from cassandra import ConsistencyLevel

parser = argparse.ArgumentParser()
parser.add_argument(
    "state",
    choices=["healthy", "failure", "recovered"]
)
args = parser.parse_args()

cluster = Cluster(
    ["127.0.0.1"],
    port=9042,
    load_balancing_policy=WhiteListRoundRobinPolicy(
        ["127.0.0.1"]
    )
)

session = cluster.connect()

REQUEST_COUNT = 1000

random.seed(42)

# Identical workload for every experiment
samples = random.sample(range(100000), REQUEST_COUNT)

configurations = [
    ("experiment_rf1", "ONE", ConsistencyLevel.ONE),
    ("experiment_rf3", "ONE", ConsistencyLevel.ONE),
    ("experiment_rf3", "QUORUM", ConsistencyLevel.QUORUM),
    ("experiment_rf3", "ALL", ConsistencyLevel.ALL)
]

results = []

try:
    for keyspace, consistency_name, consistency in configurations:

        print("\n" + "=" * 50)
        print("Cluster state:", args.state)
        print("Keyspace:", keyspace)
        print("Consistency:", consistency_name)
        print("=" * 50)

        query = session.prepare(
            f"SELECT * FROM {keyspace}.records "
            "WHERE category = ? AND record_id = ?"
        )

        query.consistency_level = consistency

        successful = 0
        failed = 0
        latencies = []
        errors = {}

        total_start = time.perf_counter()

        for index, record_id in enumerate(samples):

            category = f"category_{record_id % 100}"
            start = time.perf_counter()

            try:
                row = session.execute(
                    query,
                    (category, record_id)
                ).one()

                if row is not None:
                    successful += 1
                    latencies.append(
                        (time.perf_counter() - start) * 1000
                    )
                else:
                    failed += 1
                    errors["MissingRecord"] = (
                        errors.get("MissingRecord", 0) + 1
                    )

            except Exception as error:
                failed += 1
                name = type(error).__name__
                errors[name] = errors.get(name, 0) + 1

            if (index + 1) % 250 == 0:
                print(f"Completed {index + 1}/{REQUEST_COUNT}")

        total_time = time.perf_counter() - total_start

        success_rate = successful / REQUEST_COUNT * 100

        avg_latency = (
            sum(latencies) / len(latencies)
            if latencies else None
        )

        throughput = successful / total_time

        print("Total requests:", REQUEST_COUNT)
        print("Successful requests:", successful)
        print("Failed requests:", failed)
        print(f"Success rate: {success_rate:.2f}%")

        if avg_latency is not None:
            print(f"Average read latency: {avg_latency:.4f} ms")
        else:
            print("Average read latency: N/A")

        print(f"Successful reads/sec: {throughput:.2f}")
        print("Error types:", errors)

        results.append([
            args.state,
            keyspace,
            consistency_name,
            REQUEST_COUNT,
            successful,
            failed,
            success_rate,
            avg_latency,
            total_time,
            throughput,
            str(errors)
        ])

    filename = f"availability_{args.state}.csv"

    with open(filename, "w", newline="") as file:
        writer = csv.writer(file)

        writer.writerow([
            "Cluster_State",
            "Keyspace",
            "Consistency",
            "Total_Requests",
            "Successful",
            "Failed",
            "Success_Rate_Percent",
            "Average_Successful_Read_Latency_ms",
            "Total_Time_Seconds",
            "Successful_Reads_Per_Second",
            "Errors"
        ])

        writer.writerows(results)

    print(f"\nResults saved to {filename}")

finally:
    cluster.shutdown()
