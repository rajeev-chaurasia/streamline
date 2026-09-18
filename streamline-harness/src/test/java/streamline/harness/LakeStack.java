package streamline.harness;

import java.time.Duration;
import java.util.Map;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;

/**
 * Postgres for the catalog, SeaweedFS for S3, and Trino reading both, as in
 * the compose stack. The test JVM reaches them on mapped ports and Trino on
 * the container network, and both see the same table locations.
 */
public final class LakeStack implements AutoCloseable {
  public final Network net = Network.newNetwork();
  public final GenericContainer<?> postgres = new GenericContainer<>("postgres:17.12")
      .withNetwork(net).withNetworkAliases("postgres")
      .withEnv(Map.of("POSTGRES_USER", "lake", "POSTGRES_PASSWORD", "lake", "POSTGRES_DB", "lake"))
      .withExposedPorts(5432)
      .waitingFor(Wait.forLogMessage(".*ready to accept connections.*\\n", 2));
  public final GenericContainer<?> s3 = new GenericContainer<>("chrislusf/seaweedfs:4.56")
      .withNetwork(net).withNetworkAliases("seaweedfs")
      .withCommand("server", "-dir=/data", "-s3", "-s3.port=8333", "-volume.max=8")
      .withExposedPorts(8333)
      .waitingFor(Wait.forHttp("/status").forPort(8333).withStartupTimeout(Duration.ofMinutes(2)));
  public final GenericContainer<?> trino = new GenericContainer<>("trinodb/trino:484")
      .withNetwork(net)
      .withCopyToContainer(Transferable.of("""
          connector.name=iceberg
          iceberg.catalog.type=jdbc
          iceberg.jdbc-catalog.catalog-name=lake
          iceberg.jdbc-catalog.driver-class=org.postgresql.Driver
          iceberg.jdbc-catalog.connection-url=jdbc:postgresql://postgres:5432/lake
          iceberg.jdbc-catalog.connection-user=lake
          iceberg.jdbc-catalog.connection-password=lake
          iceberg.jdbc-catalog.default-warehouse-dir=s3://lake/warehouse
          fs.native-s3.enabled=true
          s3.endpoint=http://seaweedfs:8333
          s3.path-style-access=true
          s3.region=us-east-1
          s3.aws-access-key=lake
          s3.aws-secret-key=lakesecret
          """), "/etc/trino/catalog/lake.properties")
      .withExposedPorts(8080)
      .waitingFor(Wait.forLogMessage(".*SERVER STARTED.*\\n", 1).withStartupTimeout(Duration.ofMinutes(3)));

  public LakeStack() throws Exception {
    postgres.start();
    s3.start();
    s3.execInContainer("sh", "-c", "echo 's3.bucket.create -name lake' | weed shell");
    trino.start();
  }

  public Map<String, String> lake() {
    return Map.of(
        "uri", "jdbc:postgresql://localhost:" + postgres.getMappedPort(5432) + "/lake",
        "jdbc.user", "lake", "jdbc.password", "lake",
        "warehouse", "s3://lake/warehouse",
        "io-impl", "org.apache.iceberg.aws.s3.S3FileIO",
        "s3.endpoint", "http://localhost:" + s3.getMappedPort(8333),
        "s3.path-style-access", "true",
        "s3.access-key-id", "lake", "s3.secret-access-key", "lakesecret",
        "client.region", "us-east-1");
  }

  public String trinoUrl() {
    return "jdbc:trino://localhost:" + trino.getMappedPort(8080) + "/lake";
  }

  @Override
  public void close() {
    trino.stop();
    s3.stop();
    postgres.stop();
    net.close();
  }
}
