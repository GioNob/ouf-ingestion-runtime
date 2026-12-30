FROM scratch AS maven-repository

FROM maven:3.9.11-eclipse-temurin-21 AS build
ARG MAVEN_ARGS
WORKDIR /build
COPY --from=maven-repository / /root/.m2/repository/
COPY pom.xml .
COPY src src
COPY contracts contracts
COPY vendor/authorization-sdk vendor/authorization-sdk
RUN cd vendor/authorization-sdk && sha256sum -c SOURCE_SHA256SUMS && timeout --signal=TERM --kill-after=30s 10m mvn -B -ntp clean install
RUN mvn -B -ntp -DskipTests package

FROM build AS application-package
RUN cp /build/target/ingestion-runtime-*.jar /

FROM eclipse-temurin:21-jre-alpine
RUN apk upgrade --no-cache \
    && addgroup -g 10002 ouf \
    && adduser -S -D -H -u 10002 -G ouf ouf
WORKDIR /app
COPY --from=application-package /ingestion-runtime-*.jar app.jar
USER 10002:10002
STOPSIGNAL SIGTERM
# A process without memory ends, and the container starts it again. MemoryGuard ends the one that only collects.
ENV JDK_JAVA_OPTIONS="-XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["java","-jar","/app/app.jar"]
