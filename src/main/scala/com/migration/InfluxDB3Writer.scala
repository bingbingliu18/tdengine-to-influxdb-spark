package com.migration

import org.apache.spark.sql.DataFrame
import org.slf4j.LoggerFactory
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.net.URI
import java.time.Duration

class InfluxDB3Writer(config: MigrationConfig) extends Serializable {
  @transient private val logger = LoggerFactory.getLogger(this.getClass)
  
  def writeData(data: DataFrame, timeRange: TimeRange): Unit = {
    logger.info(s"开始写入数据到InfluxDB 3.0: ${data.count()} 条")
    
    // 提取配置参数避免序列化整个对象
    val targetUrl = config.targetUrl
    val targetToken = config.targetToken
    val targetBucket = config.targetBucket
    val targetMeasurement = config.targetMeasurement
    
    // 使用mapPartitions进行分布式写入
    val totalWritten = data.rdd.mapPartitions { partition =>
      val partitionData = partition.toList
      if (partitionData.nonEmpty) {
        val written = writePartitionToInfluxDB(partitionData, targetUrl, targetToken, targetBucket, targetMeasurement)
        Iterator(written)
      } else {
        Iterator(0)
      }
    }.collect().sum
    
    logger.info(s"数据写入完成，总计: $totalWritten 条")
  }
  
  private def writePartitionToInfluxDB(data: List[org.apache.spark.sql.Row], 
                                     targetUrl: String, 
                                     targetToken: String, 
                                     targetBucket: String, 
                                     targetMeasurement: String): Int = {
    try {
      // 创建本地HttpClient避免序列化问题
      val client = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(30))
        .build()
        
      // 转换为InfluxDB行协议 - 处理Timestamp类型
      val lines = data.map { row =>
        // 处理时间戳：可能是Long或Timestamp
        val timestamp = row.get(0) match {
          case ts: java.sql.Timestamp => ts.getTime
          case l: Long => l
          case i: Int => i.toLong
          case _ => row.getLong(0)
        }
        
        // 使用字段名获取数据
        val voltage = try { row.getAs[Double]("voltage") } catch { case _: Exception => row.getDouble(1) }
        val current = try { row.getAs[Double]("current") } catch { case _: Exception => row.getDouble(2) }
        val deviceId = try { row.getAs[String]("device_id") } catch { case _: Exception => row.getString(3) }
        
        s"${targetMeasurement},device_id=${deviceId} voltage=${voltage},current=${current} ${timestamp}000000"
      }
      
      // 分批写入
      val batchSize = 10000
      var totalWritten = 0
      
      // InfluxDB 3.0 多端点尝试
      val endpoints = Array(
        s"${targetUrl}/write",
        s"${targetUrl}/api/v2/write", 
        s"${targetUrl}/api/v3/write"
      )
      
      for (batch <- lines.grouped(batchSize)) {
        val payload = batch.mkString("\n")
        var success = false
        
        for (endpoint <- endpoints if !success) {
          try {
            val request = HttpRequest.newBuilder()
              .uri(URI.create(s"${endpoint}?db=${targetBucket}&precision=ns"))
              .header("Authorization", s"Bearer ${targetToken}")
              .header("Content-Type", "text/plain; charset=utf-8")
              .POST(HttpRequest.BodyPublishers.ofString(payload))
              .timeout(Duration.ofSeconds(30))
              .build()
            
            val response = client.send(request, HttpResponse.BodyHandlers.ofString())
            
            if (response.statusCode() == 204 || response.statusCode() == 200) {
              totalWritten += batch.size
              success = true
              println(s"InfluxDB写入成功 (${endpoint}): ${batch.size} 条记录")
            } else {
              println(s"InfluxDB写入失败 (${endpoint}): HTTP ${response.statusCode()}, 响应: ${response.body()}")
              if (response.statusCode() != 404) {
                // 非404错误，停止尝试其他端点
                return totalWritten
              }
            }
          } catch {
            case e: Exception =>
              if (endpoint == endpoints.last) {
                println(s"InfluxDB写入异常 (${endpoint}): ${e.getMessage}")
              }
          }
        }
        
        Thread.sleep(10) // 避免过载
      }
      
      totalWritten
    } catch {
      case e: Exception =>
        // 记录异常详情
        println(s"InfluxDB写入异常: ${e.getMessage}")
        e.printStackTrace()
        0
    }
  }
}
