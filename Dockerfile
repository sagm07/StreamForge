FROM eclipse-temurin:21-jre-alpine

RUN mkdir -p /app/lib

COPY common/build/libs/*.jar /app/lib/
COPY storage/build/libs/*.jar /app/lib/
COPY network/build/libs/*.jar /app/lib/
COPY client/build/libs/*.jar /app/lib/
COPY broker/build/libs/*.jar /app/lib/

ENTRYPOINT ["java", "-cp", "/app/lib/*", "com.streamforge.broker.Main"]
