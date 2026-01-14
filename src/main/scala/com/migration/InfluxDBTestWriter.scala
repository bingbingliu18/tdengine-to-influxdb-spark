package com.migration

import org.apache.spark.sql.SparkSession
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.net.URI
import java.time.Duration

object InfluxDBTestWriter {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("InfluxDB-Test-Writer")
      .getOrCreate()

    try {
      println("开始InfluxDB 3.0写入测试...")
      
      // InfluxDB配置
      val targetUrl = "https://k9lvwyq8w7-5bc2krpa3h3ehv.timestream-influxdb.us-east-1.on.aws:8181"
      val targetToken = "apiv3_Dzdf7jhRa-QCWgxUF3JolAUYAjkwTKawW4s_ajnESqPBcODmk-KOemPPrw6eZyeZdFWc3IZ1CJs1Eqcg0fPU7A"
      val targetBucket = "test"
      val targetMeasurement = "test_measurement"
      
      // 创建测试数据
      val testData = List(
        s"${targetMeasurement},device_id=test001 v1=220.5,v2=1.2 ${System.currentTimeMillis()}000000",
        s"${targetMeasurement},device_id=test002 v1=221.0,v2=1.3 ${System.currentTimeMillis() + 1000}000000",
        s"${targetMeasurement},device_id=test003 v1=219.8,v2=1.1 ${System.currentTimeMillis() + 2000}000000"
      )
      
      val payload = testData.mkString("\n")
      println(s"测试数据: $payload")
      
      // 创建HTTP客户端
      val client = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(30))
        .build()
      
      // 尝试多个端点
      val endpoints = Array(
        s"${targetUrl}/write",
        s"${targetUrl}/api/v2/write", 
        s"${targetUrl}/api/v3/write"
      )
      
      var success = false
      
      for (endpoint <- endpoints if !success) {
        try {
          println(s"尝试端点: ${endpoint}")
          
          val request = HttpRequest.newBuilder()
            .uri(URI.create(s"${endpoint}?db=${targetBucket}&precision=ns"))
            .header("Authorization", s"Bearer ${targetToken}")
            .header("Content-Type", "text/plain; charset=utf-8")
            .POST(HttpRequest.BodyPublishers.ofString(payload))
            .timeout(Duration.ofSeconds(30))
            .build()
          
          val response = client.send(request, HttpResponse.BodyHandlers.ofString())
          
          println(s"HTTP状态码: ${response.statusCode()}")
          println(s"响应内容: ${response.body()}")
          
          if (response.statusCode() == 204 || response.statusCode() == 200) {
            println(s"✅ 写入成功! 端点: ${endpoint}")
            success = true
          } else {
            println(s"❌ 写入失败! 端点: ${endpoint}, 状态码: ${response.statusCode()}")
          }
          
        } catch {
          case e: Exception =>
            println(s"❌ 端点异常: ${endpoint}, 错误: ${e.getMessage}")
            e.printStackTrace()
        }
      }
      
      if (success) {
        println("🎉 InfluxDB 3.0写入测试成功!")
      } else {
        println("💥 InfluxDB 3.0写入测试失败!")
      }
      
    } catch {
      case e: Exception =>
        println(s"测试异常: ${e.getMessage}")
        e.printStackTrace()
    } finally {
      spark.stop()
    }
  }
}
