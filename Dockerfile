FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY src src
RUN mvn -q -B package

FROM eclipse-temurin:21-jre
RUN useradd --system broker && mkdir /data && chown broker /data
COPY --from=build /src/target/mini-broker.jar /app/mini-broker.jar
USER broker
ENV MB_HOST=0.0.0.0 MB_DATA_DIR=/data
VOLUME /data
EXPOSE 9092 9093
ENTRYPOINT ["java", "-jar", "/app/mini-broker.jar"]
CMD ["server"]
