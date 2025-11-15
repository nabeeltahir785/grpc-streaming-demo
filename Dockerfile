# Build stage
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app

COPY pom.xml .
COPY src ./src

RUN mvn -B clean package

# Runtime stage
FROM eclipse-temurin:17-jre
WORKDIR /app

COPY --from=build /app/target/grpc-streaming-demo-1.0-SNAPSHOT-jar-with-dependencies.jar app.jar

EXPOSE 9090

ENTRYPOINT ["java", "-jar", "app.jar"]
