# Distributed Key-Value Store with NGINX Load Balancing

---

This project implements a **minimal distributed Key-Value Store** written in **C**, backed by a **MySQL database** and fronted by **NGINX** for load balancing and reverse proxying.

It demonstrates a scalable architecture combining:
- A **multi-threaded HTTP server** written in C
- An **in-memory LRU cache**
- **Persistent MySQL storage**
- **Consistent-hash routing** via NGINX



## System Architecture
---
![System Architecture](./images/decs.drawio.png)



## Components Overview

---

### **HTTP Server (C)**
- Handles `GET`, `POST`, `PUT`, and `DELETE` requests.
- Multi-threaded using a **thread pool**.
- Includes an **in-memory cache** with **LRU replacement policy**.
- Syncs all writes (`POST`, `PUT`, `DELETE`) with a **MySQL backend**.
- Exposes a simple REST API:
    - POST/\<key\> &rarr; create value
    - GET/\<key\> &rarr; fetch value
    - PUT/\<key\> &rarr; update value
    - DELETE/\<key\> &rarr; delete key


### **NGINX Reverse Proxy + Load Balancer**
- Listens on port `8080`.
- Proxies requests to multiple backend HTTP servers.
- Uses **consistent hashing on key** for sticky routing:
- Same key always maps to the same backend.
- Example config is given in the repo named `nginx.conf`

### **MySQL Database**
- Stores key-value pairs persistently.
- Schema:
```sql
CREATE TABLE kv (
  k VARBINARY(1024) PRIMARY KEY,
  v LONGBLOB,
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB;
```


## Load Generator

---

A simple closed-loop multi-threaded HTTP load generator written in C/C++ using pthreads and `httplib` library. It simulates two types of workloads:
- PUT ALL
- GET POPULAR

Adding new workloads in future is trivial due to modular design. Each workload corresponds to a function invoked by each threads. Here is the brief overview of both workloads:

- <b>PUT ALL</b>: Sends `POST` requests to the server using randomly generated keys and values. If key already exists in a database it overwrites the value of that key using `PUT` request.
- <b>GET POPULAR</b>: Sends `GET` requests to predefined popular keys resulting in 100% cache hit on the application server. 

Load generator accepts `num_threads`, `duration`, and `workload` as a command-line arguments and provides following <b>measurements</b> at the end:
- Total successful requests
- Total failed requests
- Throughput (req/sec)
- Average latency (ms)

Load generator sends requests to `Nginx` which forwards requests to one of two upstream application servers. <b>Consistent hashing</b> is used to distribute the load based on the key.


## Methodology

---

To evaluate the performance characteristics of our distributed key–value store, we constructed a controlled experimental environment in which CPU cores were explicitly isolated and pinned for each system component. All services including the load generator, NGINX, backend servers, and the database were deployed and executed on a single physical machine.

Experiments were conducted using our load generator. To ensure fairness and consistency across runs, the SQL database was cleared after each experiment. Each experimental run was executed for a fixed duration of 5 minutes, during which the load generator reported overall throughput and average request latency upon completion.

The number of load generator threads was increased in powers of two (e.g., 1, 2, 4, 8, …) until the system began returning failed requests.

System-level CPU and disk I/O statistics were continuously monitored throughout the experiments using the `pidstat` and `iostat` tools, allowing us to correlate application-level performance with underlying hardware resource utilization. Following table shows CPU pinning and notes for each component:
| Service                | Binary | Pinned CPU Cores | Notes |
|------------------------|-----------------------|------------------|-------|
| Load Generator         | loadgen               | 6-9                | Multi-threaded client workload generator using pthreads and `cpp-httplib` |
| NGINX                  | nginx                 | 2–3              | Acts as reverse proxy and load balancer using consistent hashing on key |
| Backend Server 1       | server1               | 4                | Thread pool of 64 threads and an LRU cache with 4096 buckets |
| Backend Server 2       | server2               | 5                | Identical to Server 1, used for horizontal scaling |
| MySQL Database Server  | mysqld                | 0–1              | Persistent storage layer |


## Results

---

### PUT ALL Workload
The PUT-ALL workload was designed to stress the database by generating write-intensive requests, ensuring that each operation resulted in persistent storage access. The workload was executed with an increasing number of client threads, and the system’s behavior was evaluated using application-level and system-level metrics.

![PUT ALL results](./images/putall.png)

As seen in figure, throughput increases with number of threads until 128 threads. After that throughput decreases due to incoming requests overwhelming disk. Latency increases linearly with number of threads. 

#### Bottleneck Analysis
`iostat` revealed consistent high disk utilization (approximately 80-95%) throughout the experiments. MySQL's CPU usage also increased with number of threads. However, there were bursts of low CPU usage (3-4%) when disk usage goes above 90%. That suggests that PUT ALL workload is <b>I/O bound</b>, with the database storage acting as a primary bottleneck. 

### GET POPULAR Workload
The GET-POPULAR workload represents a read-heavy access pattern where clients repeatedly query a small set of hot keys that are highly likely to be served from cache. This workload was designed to minimize disk accesses and primarily stress the CPU and memory subsystems by achieving a 100% cache hit rate.

![GET ALL plot](./images/get_popular.png)

Throughput for the GET-POPULAR workload is significantly higher than that of the PUT-ALL workload. Throughput increases rapidly with the number of client threads and eventually plateaus as system resources become saturated.

Latency increases with the number of threads due to increased queueing delays. As more concurrent requests arrive, they spend more time waiting in server queues before being processed, leading to higher end-to-end response times.

#### Bottleneck Analysis
As shown in the CPU utilization figure, application server CPU utilization plateaus at approximately 43%. At the same time, monitoring revealed that the NGINX process experienced very high %wait (I/O wait) values, reaching close to 90% under high load. This indicates that NGINX is frequently stalled and unable to forward incoming requests efficiently.

![app server cpu usage](./images/app_server.png)

This behavior suggests that NGINX becomes the primary bottleneck for the GET-POPULAR workload. Since NGINX is unable to forward requests fast enough, the backend application servers are under-utilized, explaining the relatively low and flat CPU usage observed at the application layer.

## Conclusion

---

This study evaluated the performance characteristics of a distributed key–value store using controlled, CPU-pinned experiments and two contrasting workloads. <b>The PUT-ALL workload exhibited I/O-bound behavior</b>. In contrast, the GET-POPULAR workload demonstrated compute-path bottlenecks. throughput plateaued as <b>NGINX became the limiting component</b>, preventing the application servers from fully utilizing available CPU resources.