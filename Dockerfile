FROM eclipse-temurin:21-jdk AS builder

WORKDIR /workspace

COPY gradlew ./
COPY gradle ./gradle
COPY build.gradle.kts settings.gradle.kts gradle.properties ./
COPY src ./src

RUN chmod +x ./gradlew
RUN ./gradlew --no-daemon clean classes copyRuntimeLibs

FROM eclipse-temurin:21-jre

WORKDIR /app

COPY --from=builder /workspace/build/classes/kotlin/main /app/classes
COPY --from=builder /workspace/build/resources/main /app/resources
COPY --from=builder /workspace/build/runtime-libs /app/libs

ENV APP_MAIN_CLASS=ru.wilddisk.Service1MainKt

ENTRYPOINT ["sh", "-c", "java -cp /app/resources:/app/classes:/app/libs/* $APP_MAIN_CLASS"]
