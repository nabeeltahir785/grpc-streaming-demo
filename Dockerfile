FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app

# Copy only pom.xml first
COPY pom.xml .

# Download dependencies early (breaks cache correctly)
RUN mvn -B -e dependency:go-offline

# Now copy the source
COPY src ./src

# Build shaded JAR
RUN mvn -B -e clean package

# Debug: list files inside target
RUN ls -lah /app/target

# Runtime image
FROM eclipse-temurin:17-jre
WORKDIR /app

# Fix: Remove '-shaded' from the filename
COPY --from=build /app/target/grpc-streaming-demo-1.0-SNAPSHOT.jar app.jar

EXPOSE 9090
ENTRYPOINT ["java", "-jar", "app.jar"]