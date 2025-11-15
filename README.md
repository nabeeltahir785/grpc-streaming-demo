# gRPC Streaming Demo (Java)

This project demonstrates all 4 gRPC communication modes:
- Unary
- Server Streaming
- Client Streaming
- Bi-Directional Streaming

It includes complete server, client, proto, Dockerfile, and docker-compose setup.

---

## Project Structure
```
src/
├── main/proto/streaming.proto
├── main/java/com/example/grpc/server   → gRPC server code
└── main/java/com/example/grpc/client   → gRPC client code
Dockerfile
docker-compose.yml
pom.xml
```


## Why Do We Need a gRPC Client & Server?

### gRPC Server
- Defines RPC methods in `.proto`.
- Implements those methods.
- Waits for requests.
- Acts as the backend service.

### gRPC Client
- Uses generated stubs to call server methods.
- Doesn't know server internals.
- Simply calls remote functions.

**Server = provides functions  
Client = calls those functions**

---

## How to Run (Without Docker)

### 1. Build project and generate proto classes
```bash
mvn clean install
```

### 2. Start the gRPC Server

```
java -jar target/grpc-streaming-demo-1.0-SNAPSHOT-jar-with-dependencies.jar
```

### 3. Run the Client

```
mvn exec:java -Dexec.mainClass="com.example.grpc.client.StreamingClient"

```

## How to Run With Docker

### Start the server container

```
docker compose up --build
```

`Server becomes available on localhost:9090`

### Run client from host machine

```
mvn exec:java -Dexec.mainClass="com.example.grpc.client.StreamingClient"

```

### Proto File

`Location:`
`src/main/proto/streaming.proto`

### Contains RPC definitions for:

* GenerateNumbers → Server Streaming
* ComputeAverage → Client Streaming
* Chat → BiDi Streaming

## Summary

This project shows:

* How gRPC generates Java classes from .proto
* How server exposes RPC methods
* How client uses stubs to call them
* How streaming works in real-time
