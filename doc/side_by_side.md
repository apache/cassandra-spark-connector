# Using Both Cassandra Connectors

Arizona Spark Cassandra Connector is an independent project owned and
maintained by Arizona. It uses a distinct package and provider name so it can
be used alongside the upstream Apache Cassandra Spark Connector.

Use these fully qualified provider names:

| Connector | Provider |
| --- | --- |
| Arizona Spark Cassandra Connector | `io.teknek.arizona.spark.connector.sql.cassandra` |
| Upstream Apache Cassandra Spark Connector | `org.apache.spark.sql.cassandra` |

Example:

```scala
val arizona = spark.read
  .format("io.teknek.arizona.spark.connector.sql.cassandra")
  .option("keyspace", "arizona_keyspace")
  .option("table", "events")
  .load()

val upstream = spark.read
  .format("org.apache.spark.sql.cassandra")
  .option("keyspace", "upstream_keyspace")
  .option("table", "events")
  .load()
```

The upstream connector registers the short name `cassandra`; Arizona registers
the distinct short name `arizona-cassandra`. Therefore, with these versions,
`format("cassandra")` selects the upstream connector and
`format("arizona-cassandra")` selects Arizona. Prefer the fully qualified
provider names above in shared applications because they make the choice
explicit and avoid confusion with other connector versions.
