FROM eclipse-temurin:17-jre-focal

# Container is intended to run spark-submit externally; include only the fat jar
WORKDIR /app
COPY target/spark-etl-1.0-SNAPSHOT.jar /app/app.jar

ENTRYPOINT ["/bin/sh", "-c", "java -jar /app/app.jar --pipeline $PIPELINE_YAML"]
