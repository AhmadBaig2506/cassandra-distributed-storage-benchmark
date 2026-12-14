
import csv
import time
import argparse

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from cassandra.cluster import Cluster
from cassandra.policies import WhiteListRoundRobinPolicy
from cassandra.concurrent import execute_concurrent_with_args
from cassandra import ConsistencyLevel

parser = argparse.ArgumentParser()
parser.add_argument("--limit", type=int, default=100000)
parser.add_argument(
    "--file",
    default="data/archive/2019-Oct.csv"
)
args = parser.parse_args()

DATASET = args.file
RECORD_LIMIT = args.limit
CHUNK_SIZE = 5000
CONCURRENCY = 100

KEYSPACES = [
    "ecommerce_rf1",
    "ecommerce_rf3"
]

cluster = Cluster(
    ["127.0.0.1"],
    port=9042,
    load_balancing_policy=WhiteListRoundRobinPolicy(
        ["127.0.0.1"]
    )
)

session = cluster.connect()

results = []

try:
    for keyspace in KEYSPACES:

        print("\n" + "=" * 50)
        print("Keyspace:", keyspace)
        print("Target records:", RECORD_LIMIT)
        print("=" * 50)

        # Clear only the new experimental table
        session.execute(
            f"TRUNCATE {keyspace}.events"
        )

        insert_query = session.prepare(
            f"INSERT INTO {keyspace}.events "
            "(user_id, event_time, record_id, "
            "event_type, product_id, category_id, "
            "category_code, brand, price, user_session) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )

        insert_query.consistency_level = (
            ConsistencyLevel.ONE
        )

        inserted = 0
        skipped = 0
        batch = []
        write_time = 0

        total_start = time.perf_counter()

        with open(
            DATASET,
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.DictReader(file)

            for record_id, row in enumerate(reader):

                try:
                    event_time = datetime.strptime(
                        row["event_time"],
                        "%Y-%m-%d %H:%M:%S UTC"
                    ).replace(tzinfo=timezone.utc)

                    price = Decimal(row["price"])

                    if not price.is_finite():
                        raise ValueError("Invalid price")

                    record = (
                        int(row["user_id"]),
                        event_time,
                        record_id,
                        row["event_type"],
                        int(row["product_id"]),
                        int(row["category_id"]),
                        row["category_code"] or None,
                        row["brand"] or None,
                        price,
                        row["user_session"] or None
                    )

                except (
                    ValueError,
                    TypeError,
                    InvalidOperation
                ):
                    skipped += 1
                    continue

                batch.append(record)

                if (
                    len(batch) >= CHUNK_SIZE
                    or inserted + len(batch) >= RECORD_LIMIT
                ):

                    start = time.perf_counter()

                    execute_concurrent_with_args(
                        session,
                        insert_query,
                        batch,
                        concurrency=CONCURRENCY,
                        raise_on_first_error=True
                    )

                    write_time += (
                        time.perf_counter() - start
                    )

                    inserted += len(batch)
                    batch.clear()

                    print(
                        f"Inserted {inserted:,}"
                        f"/{RECORD_LIMIT:,} records"
                    )

                if inserted >= RECORD_LIMIT:
                    break

            # Insert remaining records if necessary
            if batch:
                start = time.perf_counter()

                execute_concurrent_with_args(
                    session,
                    insert_query,
                    batch,
                    concurrency=CONCURRENCY,
                    raise_on_first_error=True
                )

                write_time += (
                    time.perf_counter() - start
                )

                inserted += len(batch)

        total_time = time.perf_counter() - total_start

        write_throughput = (
            inserted / write_time if write_time else 0
        )

        import_throughput = (
            inserted / total_time if total_time else 0
        )

        print("\nIMPORT RESULTS")
        print("Records inserted:", inserted)
        print("Invalid records skipped:", skipped)
        print(f"Database write time: {write_time:.4f} sec")
        print(f"Total import time: {total_time:.4f} sec")
        print(f"Write throughput: {write_throughput:.2f} rec/sec")
        print(f"Import throughput: {import_throughput:.2f} rec/sec")

        results.append([
            keyspace,
            RECORD_LIMIT,
            inserted,
            skipped,
            write_time,
            total_time,
            write_throughput,
            import_throughput
        ])

        filename = f"ecommerce_import_{RECORD_LIMIT}.csv"

        with open(filename, "w", newline="") as file:
            writer = csv.writer(file)

            writer.writerow([
                "Keyspace",
                "Target_Records",
                "Inserted_Records",
                "Skipped_Records",
                "Write_Time_Seconds",
                "Total_Import_Time_Seconds",
                "Write_Throughput",
                "Import_Throughput"
            ])

            writer.writerows(results)

    print(f"\nResults saved to {filename}")

finally:
    cluster.shutdown()
