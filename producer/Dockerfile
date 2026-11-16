FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
RUN mvn dependency:go-offline
COPY src ./src
RUN mvn --batch-mode verify

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /app/target/producer-1.0.0-all.jar /app/producer.jar
ENTRYPOINT ["java", "-jar", "/app/producer.jar"]
