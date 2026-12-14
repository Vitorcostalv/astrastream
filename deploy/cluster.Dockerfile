FROM eclipse-temurin:21-jre-jammy
RUN install -d -o 10001 -g 10001 /var/lib/astrastream /opt/astrastream
COPY --chown=10001:10001 cluster/target/cluster-0.1.0-SNAPSHOT.jar /opt/astrastream/cluster.jar
USER 10001:10001
ENTRYPOINT ["java", "-jar", "/opt/astrastream/cluster.jar"]
CMD ["server"]
