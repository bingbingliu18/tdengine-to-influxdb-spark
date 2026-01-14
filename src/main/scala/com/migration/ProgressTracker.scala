package com.migration

import org.slf4j.LoggerFactory
import java.io.{File, FileWriter, PrintWriter}
import scala.io.Source
import scala.util.Try
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

class ProgressTracker(checkpointPath: String) extends Serializable {
  @transient private val logger = LoggerFactory.getLogger(this.getClass)
  private val checkpointFile = new File(checkpointPath, "migration_progress.txt")
  
  // 确保checkpoint目录存在
  checkpointFile.getParentFile.mkdirs()
  
  private def getFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
  
  def isPartitionCompleted(partitionId: String): Boolean = {
    if (!checkpointFile.exists()) return false
    
    Try {
      val source = Source.fromFile(checkpointFile)
      try {
        source.getLines().exists(_.startsWith(s"COMPLETED:$partitionId:"))
      } finally {
        source.close()
      }
    }.getOrElse(false)
  }
  
  def markPartitionCompleted(partitionId: String, recordCount: Long): Unit = {
    val timestamp = LocalDateTime.now().format(getFormatter)
    val entry = s"COMPLETED:$partitionId:$recordCount:$timestamp"
    
    Try {
      val writer = new PrintWriter(new FileWriter(checkpointFile, true))
      try {
        writer.println(entry)
      } finally {
        writer.close()
      }
    }.recover {
      case e: Exception =>
        logger.error(s"无法写入checkpoint文件: ${checkpointFile.getPath}", e)
    }
    
    logger.info(s"标记分区完成: $partitionId，记录数: $recordCount")
  }
  
  def getProgress(): MigrationProgress = {
    if (!checkpointFile.exists()) {
      return MigrationProgress(0, 0, 0, None)
    }
    
    Try {
      val source = Source.fromFile(checkpointFile)
      try {
        val lines = source.getLines().toList
        val completedPartitions = lines.count(_.startsWith("COMPLETED:"))
        val totalRecords = lines
          .filter(_.startsWith("COMPLETED:"))
          .map(_.split(":")(2).toLong)
          .sum
        
        val lastUpdate = if (lines.nonEmpty) {
          lines.lastOption.flatMap { line =>
            Try(line.split(":")(3)).toOption
          }
        } else None
        
        MigrationProgress(completedPartitions, totalRecords, 0, lastUpdate)
      } finally {
        source.close()
      }
    }.getOrElse(MigrationProgress(0, 0, 0, None))
  }
  
  def resetProgress(): Unit = {
    if (checkpointFile.exists()) {
      checkpointFile.delete()
      logger.info("重置迁移进度")
    }
  }
  
  def logError(partitionId: String, error: String): Unit = {
    val timestamp = LocalDateTime.now().format(getFormatter)
    val entry = s"ERROR:$partitionId:$error:$timestamp"
    
    Try {
      val writer = new PrintWriter(new FileWriter(checkpointFile, true))
      try {
        writer.println(entry)
      } finally {
        writer.close()
      }
    }.recover {
      case e: Exception =>
        logger.error(s"无法写入错误日志到checkpoint文件", e)
    }
  }
}

case class MigrationProgress(
  completedPartitions: Int,
  totalRecords: Long,
  totalPartitions: Int,
  lastUpdate: Option[String]
) {
  def completionPercentage: Double = {
    if (totalPartitions == 0) 0.0
    else (completedPartitions.toDouble / totalPartitions) * 100
  }
  
  override def toString: String = {
    s"进度: $completedPartitions/$totalPartitions 分区完成 (${completionPercentage.formatted("%.2f")}%), " +
    s"总记录数: $totalRecords, 最后更新: ${lastUpdate.getOrElse("未知")}"
  }
}
