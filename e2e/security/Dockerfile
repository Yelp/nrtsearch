# Slim image for the security e2e: the installDist output on a JRE.
# Build from the repo root after ./gradlew :installDist.
FROM eclipse-temurin:25-jre
COPY build/install/nrtsearch /app
ENV PATH=/app/bin:$PATH
