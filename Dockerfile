# Image unique pour les 3 microservices : on choisit le module avec --build-arg MODULE=...
# Étape 1 : compilation avec Maven (image JDK complète)
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY .mvn .mvn
COPY mvnw pom.xml ./
COPY common/pom.xml common/
COPY monitor-service/pom.xml monitor-service/
COPY supervisor-service/pom.xml supervisor-service/
COPY philosopher-service/pom.xml philosopher-service/
# Télécharge les dépendances une seule fois (couche mise en cache tant que les pom ne changent pas)
RUN ./mvnw -q -B dependency:go-offline -DskipTests || true
COPY . .
ARG MODULE
RUN ./mvnw -q -B -DskipTests -pl ${MODULE} -am package && cp ${MODULE}/target/${MODULE}-*.jar /app.jar

# Étape 2 : image d'exécution légère (JRE seulement), utilisateur non root
FROM eclipse-temurin:21-jre
RUN useradd --system --uid 1001 app
USER app
COPY --from=build /app.jar /app/app.jar
EXPOSE 8080
ENV PORT=8080 JAVA_OPTS="-XX:MaxRAMPercentage=75"
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
