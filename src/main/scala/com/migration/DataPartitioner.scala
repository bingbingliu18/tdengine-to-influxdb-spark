package com.migration

import org.slf4j.LoggerFactory
import java.time.{LocalDateTime, ZonedDateTime, Duration}
import java.time.format.DateTimeFormatter

class DataPartitioner(config: MigrationConfig) {
  private val logger = LoggerFactory.getLogger(this.getClass)
  private val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
  
  def generateTimePartitions(): Array[TimeRange] = {
    // 支持ISO 8601格式解析
    val startTime = if (config.startTime.contains("T")) {
      ZonedDateTime.parse(config.startTime).toLocalDateTime
    } else {
      LocalDateTime.parse(config.startTime, formatter)
    }
    
    val endTime = if (config.endTime.contains("T")) {
      ZonedDateTime.parse(config.endTime).toLocalDateTime
    } else {
      LocalDateTime.parse(config.endTime, formatter)
    }
    val partitionDuration = parsePartitionSize(config.partitionSize)
    
    logger.info(s"生成时间分区: $startTime 到 $endTime，分区大小: ${config.partitionSize}")
    
    val partitions = scala.collection.mutable.ArrayBuffer[TimeRange]()
    var currentTime = startTime
    
    while (currentTime.isBefore(endTime)) {
      val nextTime = currentTime.plus(partitionDuration)
      val actualEndTime = if (nextTime.isAfter(endTime)) endTime else nextTime
      
      partitions += TimeRange(
        currentTime.format(formatter),
        actualEndTime.format(formatter)
      )
      
      currentTime = nextTime
    }
    
    logger.info(s"总共生成 ${partitions.length} 个时间分区")
    partitions.toArray
  }
  
  private def parsePartitionSize(sizeStr: String): Duration = {
    val pattern = """(\d+)([hdwmy])""".r
    
    sizeStr.toLowerCase match {
      case pattern(amount, unit) =>
        val value = amount.toInt
        unit match {
          case "h" => Duration.ofHours(value)
          case "d" => Duration.ofDays(value)
          case "w" => Duration.ofDays(value * 7)
          case "m" => Duration.ofDays(value * 30) // 近似月份
          case "y" => Duration.ofDays(value * 365) // 近似年份
          case _ => throw new IllegalArgumentException(s"不支持的时间单位: $unit")
        }
      case _ => throw new IllegalArgumentException(s"无效的分区大小格式: $sizeStr")
    }
  }
  
  def estimateOptimalPartitionSize(totalDataSize: Long, availableMemory: Long): String = {
    // 基于数据量和可用内存估算最优分区大小
    val memoryPerPartition = availableMemory / 4 // 保守估计，使用1/4内存
    val estimatedRecordsPerPartition = memoryPerPartition / 1024 // 假设每条记录1KB
    
    // 根据数据密度调整分区时间范围
    if (totalDataSize > 50L * 1024 * 1024 * 1024) { // > 50GB
      "1d" // 1天
    } else if (totalDataSize > 10L * 1024 * 1024 * 1024) { // > 10GB
      "7d" // 7天
    } else {
      "30d" // 30天
    }
  }
}
