package io.teknek.arizona.spark.connector.sql

import org.apache.spark.sql.execution.datasources.DataSource
import org.apache.spark.sql.internal.SQLConf
import org.scalatest.{FlatSpec, Matchers}
import io.teknek.arizona.spark.connector.sql.cassandra.CassandraFormat

class CassandraProviderCompatibilitySpec extends FlatSpec with Matchers {

  "Spark data source lookup" should "resolve both Cassandra connectors side by side" in {
    val arizonaProvider = DataSource.lookupDataSource(CassandraFormat, SQLConf.get)
    val upstreamProvider = DataSource.lookupDataSource("org.apache.spark.sql.cassandra", SQLConf.get)

    arizonaProvider shouldBe classOf[io.teknek.arizona.spark.connector.sql.cassandra.DefaultSource]
    upstreamProvider shouldBe classOf[org.apache.spark.sql.cassandra.DefaultSource]
  }
}
