# gRPC Microservice Example

A simple **gRPC-based microservice** with basic administration features: logging and statistics collection.

### Features:
- **ACL (access control)** for different clients
- **Logging** of called methods (supports multiple streaming clients)
- **Statistics collection** (counters for method calls) with streaming support
- **Admin module** for accessing logs and stats via streaming RPC

### Implementation details:
- No global variables - state stored in struct fields
- Concurrent logging/statistics delivery to multiple clients
- Uses **goroutines, mutexes, timers, and context** for timeouts/cancellation

### Testing:
```sh
go test -v -race
```