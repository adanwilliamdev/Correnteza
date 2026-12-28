FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY src src
COPY LICENSE .
RUN mvn -q -B package

FROM eclipse-temurin:21-jre
RUN useradd --system broker && mkdir /data && chown broker /data
COPY --from=build /src/target/correnteza.jar /app/correnteza.jar
COPY LICENSE /app/LICENSE
USER broker
ENV CORRENTEZA_HOST=0.0.0.0 CORRENTEZA_DATA_DIR=/data
VOLUME /data
EXPOSE 9092 9093
ENTRYPOINT ["java", "-jar", "/app/correnteza.jar"]
CMD ["server"]
