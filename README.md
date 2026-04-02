#### Distributed data replication system with ZooKeeper coordination.

This example includes:

**Core components**:
- **Server** (built with _Poco HTTP_) - C++ replication server with distributed locking and cross-instance data synchronization
- **zk library** - ZooKeeper C API wrapper for distributed coordination and ephemeral node-based locking

**Infrastructure**:
- **docker-compose.yml** - multi-instance deployment with ZooKeeper cluster (2 replica servers + ZooKeeper)
- **sync_test.py** - Python test script to validate data replication between instances

**Features**:
- Binary serialization for efficient data transfer
- Distributed locking via ZooKeeper ephemeral nodes
- HTTP-based cross-instance replication
- Thread pool-based request handling (Boost ASIO)
