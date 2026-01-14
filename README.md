# TDengine to InfluxDB 3.0 Migration Tool

High-performance data migration solution from TDengine to InfluxDB 3.0 using Apache Spark with REST API.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Spark](https://img.shields.io/badge/Apache%20Spark-3.4.0-orange.svg)](https://spark.apache.org/)
[![TDengine](https://img.shields.io/badge/TDengine-3.0.5+-green.svg)](https://www.taosdata.com/)
[![InfluxDB](https://img.shields.io/badge/InfluxDB-3.0-blue.svg)](https://www.influxdata.com/)

## 🚀 Features

- **REST API Based**: No native library dependencies, pure Java implementation
- **Parallel Processing**: Distributed processing with Apache Spark
- **Time-based Partitioning**: Daily partitioning for efficient data migration
- **Batch Writing**: Optimized batch size (5000 records/batch) for high throughput
- **S3 Configuration Support**: Load configuration from S3 for cloud deployments
- **AWS EMR Ready**: Tested and optimized for AWS EMR clusters
- **1:1 Data Mapping**: Preserves original data structure with all fields

## 📊 Performance

- **Throughput**: ~700,000 records/minute
- **Test Results**: 1.9M records migrated in 2 minutes 40 seconds
- **Scalability**: Linear scaling with Spark executors

## 🏗️ Architecture

```
TDengine (REST API JDBC)
    ↓
Apache Spark DataFrame
    ↓
RDD Parallel Processing (4 executors × 3 cores)
    ↓
HTTP Batch Write (5000 records/batch)
    ↓
InfluxDB 3.0 (Line Protocol)
```

## 📁 Project Structure

```
tdengine-influxdb3-migration/
├── src/main/scala/com/migration/
│   └── TDengineToInfluxDB3MigrationNative.scala  # Main migration program
├── conf/
│   ├── voltage_migration_may_native.conf         # May migration config
│   ├── voltage_migration_jun.conf                # June migration config
│   └── device_migration_*.conf                   # Other configs
├── pom.xml                                        # Maven configuration
└── README.md
```

## 🛠️ Prerequisites

- **Java**: 11+
- **Apache Spark**: 3.4.0+
- **Scala**: 2.12
- **Maven**: 3.6+
- **TDengine**: 3.0.5+ (source)
- **InfluxDB**: 3.0+ (target)

## 🚀 Quick Start

### 1. Build the Project

```bash
mvn clean package
```

This generates: `target/tdengine-influxdb3-spark-migration-1.0.0.jar`

### 2. Configure Migration

Create a configuration file (e.g., `conf/migration.conf`):

```hocon
tdengine {
  host = "your-tdengine-host"
  port = 6030
  database = "voltage_db"
  username = "root"
  password = "your_password"
  table = "voltage_data"
}

influxdb {
  url = "https://your-influxdb-host:8181"
  token = "your-influxdb-token"
  organization = "your-org"
  bucket = "your-bucket"
  measurement = "voltage_data"
}

migration {
  start_date = "2025-06-01"
  end_date = "2025-06-07"
  batch_size = 5000
}
```

### 3. Run Migration

#### Local Mode

```bash
spark-submit \
  --class com.migration.TDengineToInfluxDB3MigrationNative \
  --master local[4] \
  --conf spark.executor.memory=4g \
  target/tdengine-influxdb3-spark-migration-1.0.0.jar \
  conf/migration.conf
```

#### AWS EMR Mode

```bash
aws emr add-steps \
  --cluster-id j-XXXXXXXXXXXXX \
  --steps Type=Spark,Name="TDengine-InfluxDB-Migration",\
Args=[--class,com.migration.TDengineToInfluxDB3MigrationNative,\
--conf,spark.executor.memory=12g,\
--conf,spark.executor.cores=3,\
--conf,spark.executor.instances=4,\
s3://your-bucket/jars/tdengine-influxdb3-spark-migration-1.0.0.jar,\
s3://your-bucket/configs/migration.conf]
```

## 📝 Configuration Parameters

### TDengine Configuration

| Parameter | Description | Example |
|-----------|-------------|---------|
| `host` | TDengine server host | `your-tdengine-host` |
| `port` | TDengine port (REST API uses 6041) | `6030` |
| `database` | Source database name | `voltage_db` |
| `username` | TDengine username | `root` |
| `password` | TDengine password | `your_password` |
| `table` | Source table name | `voltage_data` |

### InfluxDB Configuration

| Parameter | Description | Example |
|-----------|-------------|---------|
| `url` | InfluxDB 3.0 endpoint | `https://host:8181` |
| `token` | InfluxDB API token | `apiv3_xxx...` |
| `organization` | InfluxDB organization/database | `device` |
| `bucket` | InfluxDB bucket/database | `device` |
| `measurement` | Target measurement name | `voltage_data` |

### Migration Configuration

| Parameter | Description | Default |
|-----------|-------------|---------|
| `start_date` | Migration start date (YYYY-MM-DD) | Required |
| `end_date` | Migration end date (YYYY-MM-DD) | Required |
| `batch_size` | Records per batch | `5000` |

## ⚙️ Spark Configuration

### Recommended Settings

```bash
--conf spark.executor.memory=12g
--conf spark.executor.cores=3
--conf spark.executor.instances=4
--conf spark.default.parallelism=28
--conf spark.sql.shuffle.partitions=28
```

### Performance Tuning

| Data Volume | Executors | Memory/Executor | Cores/Executor |
|-------------|-----------|-----------------|----------------|
| < 1M records | 2 | 4GB | 2 |
| 1M - 10M | 4 | 8GB | 3 |
| 10M - 100M | 8 | 12GB | 4 |
| > 100M | 16+ | 16GB | 4 |

## 🔍 Data Mapping

### Source Schema (TDengine)

```sql
CREATE TABLE voltage_data (
  ts TIMESTAMP,
  device_id VARCHAR(50),
  location VARCHAR(50),
  v1 FLOAT,
  v2 FLOAT,
  ...
  v15 FLOAT
);
```

### Target Schema (InfluxDB Line Protocol)

```
voltage_data,device_id=d000001,location=loc001 v1=220.5,v2=221.3,...,v15=222.1 1714521600000000000
```

- **Tags**: `device_id`, `location`
- **Fields**: `v1` through `v15` (15 voltage channels)
- **Timestamp**: Nanosecond precision

## 📈 Monitoring

### Check Migration Progress

```bash
# View Spark logs
tail -f /var/log/spark/spark-application.log

# Query target data count
influxdb3 query \
  --database device \
  --host "https://your-host:8181" \
  --token "your-token" \
  "SELECT count(*) FROM voltage_data WHERE time >= '2025-06-01T00:00:00Z'"
```

### Verify Data Consistency

```bash
# Source count (TDengine)
curl -u root:your_password -d "SELECT COUNT(*) FROM voltage_db.voltage_data WHERE ts >= '2025-06-01 00:00:00' AND ts < '2025-06-08 00:00:00'" http://tdengine-host:6041/rest/sql

# Target count (InfluxDB)
influxdb3 query --database device --host "https://influxdb-host:8181" --token "token" "SELECT count(*) FROM voltage_data WHERE time >= '2025-06-01T00:00:00Z' AND time < '2025-06-08T00:00:00Z'"
```

## 🐛 Troubleshooting

### Common Issues

1. **Connection Timeout**
   - Check network connectivity between Spark cluster and TDengine/InfluxDB
   - Verify firewall rules allow traffic on ports 6041 (TDengine REST) and 8181 (InfluxDB)

2. **Out of Memory**
   - Reduce `batch_size` in configuration
   - Increase `spark.executor.memory`
   - Reduce date range (migrate smaller time windows)

3. **Slow Performance**
   - Increase number of executors
   - Adjust `spark.default.parallelism`
   - Check network bandwidth

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## 📧 Contact

For questions or support, please open an issue on GitHub.

## 🙏 Acknowledgments

- [Apache Spark](https://spark.apache.org/)
- [TDengine](https://www.taosdata.com/)
- [InfluxDB](https://www.influxdata.com/)

---

**Built with ❤️ for high-performance time-series data migration**
