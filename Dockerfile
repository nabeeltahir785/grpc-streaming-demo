FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app

# Copy only pom.xml first (dependency cache layer)
COPY pom.xml .
RUN mvn -B -e dependency:go-offline

# Copy source and build
COPY src ./src
RUN mvn -B -e clean package -DskipTests

# Runtime image
FROM eclipse-temurin:17-jre
WORKDIR /app

COPY --from=build /app/target/grpc-streaming-demo-1.0-SNAPSHOT.jar app.jar

# gRPC on 9090, REST on 8080
EXPOSE 9090 8080

# Default: start gRPC server (override via docker-compose command)
ENTRYPOINT ["java", "-jar", "app.jar"]