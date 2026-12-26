# syntax=docker/dockerfile:1
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
RUN --mount=type=cache,target=/root/.m2 mvn -q -B dependency:go-offline
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -q -B package

# Flink application mode: the job jar sits in usrlib and the jobmanager runs it on start.
FROM flink:2.2.1-java21
COPY --from=build /src/target/stream-job.jar /opt/flink/usrlib/stream-job.jar
# Shared checkpoint directory (a named volume mounted on both jobmanager and taskmanager).
USER root
RUN mkdir -p /flink-checkpoints && chown flink:flink /flink-checkpoints
USER flink
