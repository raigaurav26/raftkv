FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY src ./src
RUN mvn -B -q -DskipTests package

FROM eclipse-temurin:21-jre
RUN useradd --system --uid 10001 raftkv && mkdir /data && chown raftkv /data
COPY --from=build /src/target/raftkv-*.jar /app/raftkv.jar
USER raftkv
VOLUME /data
EXPOSE 8081 8082 8083
ENTRYPOINT ["java", "-jar", "/app/raftkv.jar"]
