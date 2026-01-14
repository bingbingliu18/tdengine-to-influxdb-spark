package com.migration

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import com.typesafe.config.ConfigFactory
import org.slf4j.LoggerFactory
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

object TDengineToInfluxDB3Migration {
  private val logger = LoggerFactory.getLogger(this.getClass)
  
  def main(args: Array[String]): Unit = {
    val configFileName = if (args.length > 0) args(0) else "voltage_migration.conf"
    val config = ConfigFactory.load()
    
    val spark = SparkSession.builder()
      .appName("TDengine-InfluxDB3-Migration")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()

    try {
      // 从本地文件读取配置（通过--files传递）
      val configFile = new java.io.File(configFileName)
      val migrationConfig = if (configFile.exists()) {
        MigrationConfig.fromFile(configFileName)
      } else {
        MigrationConfig.fromConfig(config)
      }
      val partitioner = new DataPartitioner(migrationConfig)
      val reader = new TDengineReader(spark, migrationConfig)
      val writer = new InfluxDB3Writer(migrationConfig)
      val tracker = new ProgressTracker(migrationConfig.checkpointPath)
      
      logger.info(s"开始迁移任务: ${migrationConfig.sourceTable} -> ${migrationConfig.targetMeasurement}")
      
      val timeRanges = partitioner.generateTimePartitions()
      val totalPartitions = timeRanges.length
      
      // 过滤未完成的分区
      val pendingPartitions = timeRanges.zipWithIndex.filterNot { case (_, index) =>
        tracker.isPartitionCompleted(s"partition_${index}")
      }
      
      logger.info(s"总分区数: $totalPartitions, 待处理: ${pendingPartitions.length}, 已完成: ${totalPartitions - pendingPartitions.length}")
      
      // 广播配置，避免序列化整个对象
      val configBroadcast = spark.sparkContext.broadcast(migrationConfig)
      
      // 并行处理：每个分区独立读取和写入
      val partitionsRDD = spark.sparkContext.parallelize(pendingPartitions, pendingPartitions.length)
      
      val results = partitionsRDD.map { case (timeRange, index) =>
        val partitionId = s"partition_${index}"
        val config = configBroadcast.value
        
        try {
          // 在executor中独立读取数据（不使用SparkSession）
          val data = MigrationConfig.readDataDirectly(timeRange, config)
          
          if (data.nonEmpty) {
            // 直接写入InfluxDB
            val written = MigrationConfig.writeDataDirectly(data, config)
            
            // 标记完成（需要通过其他方式，因为tracker不可序列化）
            (partitionId, written.toLong, true, "")
          } else {
            (partitionId, 0L, true, "no data")
          }
        } catch {
          case e: Exception =>
            (partitionId, 0L, false, e.getMessage)
        }
      }.collect()
      
      // 在Driver端更新进度
      results.foreach { case (partitionId, recordCount, success, error) =>
        if (success) {
          tracker.markPartitionCompleted(partitionId, recordCount)
          logger.info(s"$partitionId 完成，记录数: $recordCount")
        } else {
          tracker.logError(partitionId, error)
          logger.error(s"$partitionId 失败: $error")
        }
      }
      
      // 汇总结果
      val successCount = results.count(_._3)
      val totalRecords = results.map(_._2).sum
      val failures = results.filterNot(_._3)
      
      logger.info(s"迁移任务完成: 成功 $successCount/${results.length} 个分区, 总记录数: $totalRecords")
      
      if (failures.nonEmpty) {
        logger.error(s"失败的分区: ${failures.map(_._1).mkString(", ")}")
      }
      
      configBroadcast.destroy()
      
    } catch {
      case e: Exception =>
        logger.error("迁移任务失败", e)
        throw e
    } finally {
      spark.stop()
    }
  }
}

case class MigrationConfig(
  sourceRestUrl: String,
  sourceUsername: String,
  sourcePassword: String,
  sourceDatabase: String,
  sourceTable: String,
  targetUrl: String,
  targetToken: String,
  targetOrg: String,
  targetBucket: String,
  targetMeasurement: String,
  startTime: String,
  endTime: String,
  partitionSize: String,
  batchSize: Int,
  checkpointPath: String
)

object MigrationConfig {
  def fromFile(filename: String): MigrationConfig = {
    val config = com.typesafe.config.ConfigFactory.parseFile(new java.io.File(filename))
    fromConfig(config)
  }
  
  def fromConfig(config: com.typesafe.config.Config): MigrationConfig = {
    MigrationConfig(
      sourceRestUrl = config.getString("migration.source.rest-url"),
      sourceUsername = config.getString("migration.source.username"),
      sourcePassword = config.getString("migration.source.password"),
      sourceDatabase = config.getString("migration.source.database"),
      sourceTable = config.getString("migration.source.table"),
      targetUrl = config.getString("migration.target.url"),
      targetToken = config.getString("migration.target.token"),
      targetOrg = config.getString("migration.target.org"),
      targetBucket = config.getString("migration.target.bucket"),
      targetMeasurement = config.getString("migration.target.measurement"),
      startTime = config.getString("migration.time-range.start"),
      endTime = config.getString("migration.time-range.end"),
      partitionSize = config.getString("migration.partition.size"),
      batchSize = config.getInt("migration.batch-size"),
      checkpointPath = config.getString("migration.checkpoint.path")
    )
  }
  
  // 在executor中直接读取TDengine数据
  def readDataDirectly(timeRange: TimeRange, config: MigrationConfig): List[Map[String, Any]] = {
    import java.net.http.{HttpClient, HttpRequest, HttpResponse}
    import java.net.URI
    import java.util.Base64
    
    val httpClient = HttpClient.newHttpClient()
    val auth = Base64.getEncoder.encodeToString(s"${config.sourceUsername}:${config.sourcePassword}".getBytes)
    val sql = s"SELECT * FROM ${config.sourceDatabase}.${config.sourceTable} WHERE ts >= '${timeRange.start}' AND ts < '${timeRange.end}'"
    
    val request = HttpRequest.newBuilder()
      .uri(URI.create(config.sourceRestUrl))
      .header("Authorization", s"Basic $auth")
      .header("Content-Type", "application/x-www-form-urlencoded")
      .POST(HttpRequest.BodyPublishers.ofString(sql))
      .build()
    
    val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
    
    if (response.statusCode() == 200) {
      parseJsonResponse(response.body())
    } else {
      throw new RuntimeException(s"TDengine query failed: ${response.statusCode()}")
    }
  }
  
  def parseJsonResponse(jsonResponse: String): List[Map[String, Any]] = {
    import org.json4s._
    import org.json4s.jackson.JsonMethods._
    
    implicit val formats = DefaultFormats
    val json = parse(jsonResponse)
    
    val code = (json \ "code").extract[Int]
    if (code != 0) {
      throw new RuntimeException(s"TDengine error: code=$code")
    }
    
    val columnMeta = (json \ "column_meta").extract[List[List[JValue]]].map(_(0).extract[String])
    val data = (json \ "data").extract[List[List[Any]]]
    
    data.map { row =>
      columnMeta.zip(row).toMap
    }
  }
  
  // 在executor中直接写入InfluxDB
  def writeDataDirectly(data: List[Map[String, Any]], config: MigrationConfig): Int = {
    import java.net.http.{HttpClient, HttpRequest, HttpResponse}
    import java.net.URI
    import java.time.Duration
    
    val httpClient = HttpClient.newBuilder()
      .connectTimeout(Duration.ofSeconds(30))
      .build()
    
    // 转换为Line Protocol
    val lines = data.map { row =>
      val timestamp = row.get("ts") match {
        case Some(ts: Long) => ts
        case Some(ts: Int) => ts.toLong
        case Some(ts: String) => 
          // 解析ISO 8601格式: "2025-03-01T00:02:18.000Z"
          java.time.Instant.parse(ts).toEpochMilli
        case Some(ts: BigInt) => ts.toLong
        case _ => System.currentTimeMillis()
      }
      
      val voltage = row.getOrElse("voltage", 0.0) match {
        case v: Double => v
        case v: Int => v.toDouble
        case v: Long => v.toDouble
        case v: BigInt => v.toDouble
        case v: String => v.toDouble
        case _ => 0.0
      }
      
      val current = row.getOrElse("current", 0.0) match {
        case c: Double => c
        case c: Int => c.toDouble
        case c: Long => c.toDouble
        case c: BigInt => c.toDouble
        case c: String => c.toDouble
        case _ => 0.0
      }
      
      val deviceId = row.getOrElse("device_id", "unknown").toString
      
      s"${config.targetMeasurement},device_id=${deviceId} voltage=${voltage},current=${current} ${timestamp}000000"
    }
    
    // 批量写入
    val batchSize = 10000
    var totalWritten = 0
    
    for (batch <- lines.grouped(batchSize)) {
      val payload = batch.mkString("\n")
      
      val request = HttpRequest.newBuilder()
        .uri(URI.create(s"${config.targetUrl}/write?db=${config.targetBucket}&precision=ns"))
        .header("Authorization", s"Bearer ${config.targetToken}")
        .header("Content-Type", "text/plain; charset=utf-8")
        .POST(HttpRequest.BodyPublishers.ofString(payload))
        .timeout(Duration.ofSeconds(30))
        .build()
      
      val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
      
      if (response.statusCode() == 204 || response.statusCode() == 200) {
        totalWritten += batch.size
      } else {
        throw new RuntimeException(s"InfluxDB write failed: ${response.statusCode()}")
      }
      
      Thread.sleep(10)
    }
    
    totalWritten
  }
}

case class TimeRange(start: String, end: String)
