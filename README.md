# Distributed Key-Value Store with NGINX Load Balancing

This project implements a **minimal distributed Key-Value Store** written in **C**, backed by a **MySQL database** and fronted by **NGINX** for load balancing and reverse proxying.

It demonstrates a scalable architecture combining:
- A **multi-threaded HTTP server** written in C
- An **in-memory LRU cache**
- **Persistent MySQL storage**
- **Consistent-hash (sticky key) routing** via NGINX

---

## System Architecture
![System Architecture](./images/decs.drawio.png)


---

## Components Overview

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