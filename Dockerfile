FROM maven:3.9-eclipse-temurin-21 AS build
ARG MODULE
WORKDIR /src
COPY . .
RUN mvn -B -pl ${MODULE} -am package -DskipTests

FROM eclipse-temurin:21-jre-alpine
ARG MODULE
RUN apk add --no-cache libstdc++ && adduser -D app
USER app
COPY --from=build /src/${MODULE}/target/${MODULE}-*.jar /app.jar
ENTRYPOINT ["java","-jar","/app.jar"]
