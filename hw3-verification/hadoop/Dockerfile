FROM apache/hadoop:3.5.0 AS hadoop
FROM eclipse-temurin:17-jdk AS compile
COPY --from=hadoop /opt/hadoop/share/hadoop /deps
COPY Events.java /src/Events.java
RUN mkdir -p /classes && javac --release 11 -cp '/deps/common/*:/deps/common/lib/*:/deps/mapreduce/*' -d /classes /src/Events.java \
    && jar --create --file /events.jar -C /classes .
FROM hadoop
COPY --from=compile /events.jar /lab/events.jar

