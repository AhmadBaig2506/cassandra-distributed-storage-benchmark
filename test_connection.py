
from cassandra.cluster import Cluster
from cassandra.policies import WhiteListRoundRobinPolicy

cluster = Cluster(
    ['127.0.0.1'],
    port=9042,
    load_balancing_policy=WhiteListRoundRobinPolicy(
        ['127.0.0.1']
    )
)

session = cluster.connect()

print("Successfully connected to Cassandra!")

rows = session.execute(
    "SELECT cluster_name, release_version FROM system.local"
)

for row in rows:
    print("Cluster name:", row.cluster_name)
    print("Cassandra version:", row.release_version)

cluster.shutdown()
