FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN mvn -B -ntp package

FROM flink:1.20.5-scala_2.12-java17
COPY --from=build /build/target/windowing.jar /opt/flink/usrlib/windowing.jar
