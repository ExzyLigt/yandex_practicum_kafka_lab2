# Stage 1: build
FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /workspace
COPY pom.xml .
RUN mvn -q -DskipTests dependency:go-offline
COPY src ./src
RUN mvn -q -DskipTests package

# Stage 2: runtime
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /workspace/target/kafka-streams-filter-1.0.0.jar /app/kafka-app.jar
ENTRYPOINT ["java","-jar","/app/kafka-app.jar"]
