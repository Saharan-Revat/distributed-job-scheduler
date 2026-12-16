FROM eclipse-temurin:21-jdk AS build
WORKDIR /app
COPY services/worker-java/.mvn .mvn
COPY services/worker-java/mvnw services/worker-java/pom.xml ./
# The cache keeps Maven and the libraries between builds.
COPY services/worker-java/src/main src/main
RUN --mount=type=cache,target=/root/.m2 ./mvnw -q package -DskipTests

FROM eclipse-temurin:21-jre
# tini runs as PID 1. A process that is PID 1 ignores SIGKILL from inside its own
# container, which would make forced-crash tests do nothing.
RUN apt-get update && apt-get install -y --no-install-recommends tini procps \
  && rm -rf /var/lib/apt/lists/* && useradd --uid 10001 app
WORKDIR /app
COPY --from=build /app/target/lib lib
COPY --from=build /app/target/worker-java.jar .
ARG VERSION=dev
ENV DJS_SERVICE_VERSION=$VERSION
USER app
ENTRYPOINT ["tini", "--"]
# Out of memory ends the process, so that its jobs are recovered like after any crash.
CMD ["java", "-XX:MaxRAMPercentage=50", "-XX:+UseSerialGC", "-XX:+ExitOnOutOfMemoryError", "-jar", "worker-java.jar"]
