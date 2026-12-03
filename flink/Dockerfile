FROM maven:3.9-eclipse-temurin-17 AS builder
WORKDIR /build

# 1) Cache Maven dependencies until pom.xml changes
COPY pom.xml ./
RUN mvn -B dependency:go-offline

# 2) Compile, run unit tests, and build shaded fat JAR
COPY src ./src
RUN mvn -B package

FROM apache/flink:1.20.1-java17
COPY --from=builder --chown=9999:9999 /build/target/transit-flink-job.jar /opt/flink/usrlib/transit-flink-job.jar
USER 9999
