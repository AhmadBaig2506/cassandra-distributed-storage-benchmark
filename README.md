\# Cassandra Distributed Storage Benchmark



\## Cloud Computing Final Project



Performance Evaluation of Distributed Data Processing and Storage Using PySpark and Cassandra.



This repository contains the Cassandra storage and performance evaluation portion of the project.



\## Project Objectives



\- Deploy a three-node Apache Cassandra cluster using Docker.

\- Evaluate replication factors RF1 and RF3.

\- Measure database throughput and latency.

\- Evaluate partition key cardinality and data distribution.

\- Analyze consistency levels and fault tolerance.

\- Benchmark real-world e-commerce data ingestion.

\- Integrate processed data from the Python and PySpark portion.



\## Technologies



\- Apache Cassandra 4.1.12

\- Docker Desktop

\- Docker Compose

\- Python

\- Cassandra Python Driver 3.30.1

\- CQL

\- REES46 E-commerce Dataset



\## Architecture



Three Cassandra nodes operate within a Docker network. Each node has a 2 GB JVM heap. Python applications connect through localhost on port 9042.



All three nodes run on a single physical computer, simulating a distributed database environment.



\## Repository Files



| File | Description |

|---|---|

| docker-compose.yml | Three-node Cassandra configuration |

| schema.cql | Database keyspaces and tables |

| requirements.txt | Python dependencies |

| test\_connection.py | Connection verification |

| benchmark.py | Replication and throughput experiments |

| availability.py | Availability and consistency experiments |

| partition\_benchmark.py | Partition cardinality experiments |

| ecommerce\_import.py | Real-world dataset ingestion |

| \*.csv | Previously collected experimental results |



\## Installation



Install Docker Desktop, Python, and Git.



Allocate sufficient memory to Docker Desktop. Approximately 12–16 GB is recommended.



Clone the repository:



```powershell

git clone https://github.com/AhmadBaig2506/cassandra-distributed-storage-benchmark.git

cd cassandra-distributed-storage-benchmark

```



Install dependencies:



```powershell

python -m pip install -r requirements.txt

```



\## Start Cassandra



Start the first node:



```powershell

docker compose up -d cassandra-node1

```



Wait until the node shows UN:



```powershell

docker exec cassandra-node1 nodetool status

```



Start the second node:



```powershell

docker compose up -d cassandra-node2

```



Wait until both nodes show UN before starting the third node:



```powershell

docker compose up -d cassandra-node3

```



Verify the cluster:



```powershell

docker exec cassandra-node1 nodetool status

```



All three nodes must show UN (Up Normal).



\## Initialize the Database



On a fresh cluster, run:



```powershell

docker cp schema.cql cassandra-node1:/tmp/schema.cql

docker exec cassandra-node1 cqlsh -f /tmp/schema.cql

```



Verify the Python connection:



```powershell

python test\_connection.py

```



\## Experiment 1: Replication Performance



```powershell

python benchmark.py

```



Evaluates write throughput and read performance for replication factors 1 and 3.



\## Experiment 2: Fault Tolerance and Availability



Run the availability script with all nodes operational to establish a baseline.



Stop the second node:



```powershell

docker stop cassandra-node2

```



Repeat the availability experiment under node failure.



Restart the second node:



```powershell

docker start cassandra-node2

```



Wait for all nodes to show UN and repeat the availability experiment.



Compare RF1 and RF3 under consistency levels ONE, QUORUM, and ALL, where applicable.



Inspect availability.py for its command-line arguments before running.



\## Experiment 3: Partition Cardinality



```powershell

python partition\_benchmark.py

```



Compares low, medium, and high partition key cardinality using 100,000 records.



Metrics include write throughput, read throughput, latency, and data distribution.



\## Experiment 4: Real-World E-Commerce Data



Download the dataset from:



https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store



Extract the October 2019 dataset into:



```text

data/archive/2019-Oct.csv

```



Run the ingestion benchmarks:



```powershell

python ecommerce\_import.py --limit 10000

python ecommerce\_import.py --limit 100000

python ecommerce\_import.py --limit 1000000

```



Each import resets the e-commerce experiment tables.



Compare ingestion performance between RF1 and RF3.



\## Python and PySpark Integration



The processing component exports a cleaned CSV containing the original nine dataset columns.



Import the processed output using:



```powershell

python ecommerce\_import.py --limit 1000000 --file data/cleaned\_events.csv

```



This demonstrates the complete data processing and distributed storage pipeline.



\## Performance Metrics



\- Execution time

\- Write throughput

\- Read throughput

\- Average read latency

\- Request success rate

\- Replication overhead

\- Partition distribution

\- Fault tolerance



\## Experimental Guidelines



\- Run experiments on the same physical hardware when possible.

\- Do not run PySpark and Cassandra benchmarks simultaneously.

\- Record CPU, RAM, operating system, and Docker resource allocation.

\- Preserve original results separately from new measurements.

\- Repeat experiments to evaluate performance variability.

\- Ensure all three nodes are operational before healthy-cluster experiments.



\## Stop the Cluster



```powershell

docker compose stop

```



Do not delete Docker volumes unless intentionally resetting the database.



\## Limitations



The Cassandra nodes share one physical computer. Results demonstrate distributed database behavior in a local containerized environment rather than performance across independent physical servers.



The raw dataset is excluded from this repository due to its size.



