package com.migration

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.slf4j.LoggerFactory
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.net.URI
import java.util.Base64
import org.apache.spark.sql.types._
import org.apache.spark.sql.Row
import scala.collection.JavaConverters._

class TDengineReader(spark: SparkSession, config: MigrationConfig) extends Serializable {
  @transient private val logger = LoggerFactory.getLogger(this.getClass)
  
  private val restUrl = config.sourceRestUrl
  private val username = config.sourceUsername
  private val password = config.sourcePassword
  private val database = config.sourceDatabase
  private val table = config.sourceTable
  
  def readTimeRange(timeRange: TimeRange): DataFrame = {
    val logger = LoggerFactory.getLogger(this.getClass)
    logger.info(s"读取TDengine数据: ${timeRange.start} - ${timeRange.end}")
    
    // 每次创建新的HttpClient避免序列化问题
    val httpClient = HttpClient.newHttpClient()
    val auth = Base64.getEncoder.encodeToString(s"$username:$password".getBytes)
    
    val sql = s"SELECT * FROM $database.$table WHERE ts >= '${timeRange.start}' AND ts < '${timeRange.end}'"
    logger.info(s"执行REST查询: $sql")
    
    val request = HttpRequest.newBuilder()
      .uri(URI.create(restUrl))
      .header("Authorization", s"Basic $auth")
      .header("Content-Type", "application/x-www-form-urlencoded")
      .POST(HttpRequest.BodyPublishers.ofString(sql))
      .build()
    
    val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
    
    if (response.statusCode() == 200) {
      parseResponse(response.body())
    } else {
      throw new RuntimeException(s"TDengine REST API error: ${response.statusCode()}, body: ${response.body()}")
    }
  }
  
  private def parseResponse(jsonResponse: String): DataFrame = {
    import org.json4s._
    import org.json4s.jackson.JsonMethods._
    
    implicit val formats = DefaultFormats
    val json = parse(jsonResponse)
    
    val code = (json \ "code").extract[Int]
    if (code != 0) {
      val desc = (json \ "desc").extractOpt[String].getOrElse("Unknown error")
      throw new RuntimeException(s"TDengine query failed: code=$code - $desc")
    }
    
    // 更健壮的解析
    val columnMeta = (json \ "column_meta").extract[List[List[JValue]]].map { col =>
      val colName = col(0).extract[String]
      val colType = col(1).extract[String]
      val colSize = if (col.length > 2) col(2).extract[Int] else 0
      (colName, colType, colSize)
    }
    
    val data = (json \ "data").extract[List[List[JValue]]].map(_.map {
      case JString(s) => s
      case JInt(i) => i.toLong
      case JDouble(d) => d
      case JBool(b) => b
      case JNull => null
      case other => other.extract[String]
    })
    
    // 简化：所有数值类型都用String，让Spark自动推断
    val schema = StructType(columnMeta.map { case (colName, colType, _) =>
      StructField(colName, StringType, nullable = true)
    })
    
    val rows = data.map(row => Row.fromSeq(row.map(_.toString)))
    val df = spark.createDataFrame(rows.asJava, schema)
    
    // 转换数据类型
    val finalDf = columnMeta.zipWithIndex.foldLeft(df) { case (currentDf, ((colName, colType, _), index)) =>
      colType match {
        case "TIMESTAMP" => currentDf.withColumn(colName, to_timestamp(col(colName)))
        case "DOUBLE" | "FLOAT" => currentDf.withColumn(colName, col(colName).cast("double"))
        case "INT" => currentDf.withColumn(colName, col(colName).cast("int"))
        case "BIGINT" => currentDf.withColumn(colName, col(colName).cast("long"))
        case _ => currentDf
      }
    }
    
    logger.info(s"成功读取 ${finalDf.count()} 条数据")
    finalDf
  }
  
  def getTableSchema(): DataFrame = {
    val logger = LoggerFactory.getLogger(this.getClass)
    val httpClient = HttpClient.newHttpClient()
    val auth = Base64.getEncoder.encodeToString(s"$username:$password".getBytes)
    val sql = s"DESCRIBE $database.$table"
    
    val request = HttpRequest.newBuilder()
      .uri(URI.create(restUrl))
      .header("Authorization", s"Basic $auth")
      .header("Content-Type", "application/x-www-form-urlencoded")
      .POST(HttpRequest.BodyPublishers.ofString(sql))
      .build()
    
    val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
    
    if (response.statusCode() == 200) {
      parseResponse(response.body())
    } else {
      throw new RuntimeException(s"TDengine REST API error: ${response.statusCode()}")
    }
  }
}
