# Changelog

All notable changes to this project will be documented in this file.

## [1.0.0] - 2026-01-14

### Added
- Initial release of TDengine to InfluxDB 3.0 migration tool
- REST API based JDBC connection (no native library dependencies)
- Parallel processing with Apache Spark
- Time-based daily partitioning
- Batch writing optimization (5000 records/batch)
- S3 configuration file support
- AWS EMR deployment support
- 1:1 data mapping with multi-field support

### Features
- Migrates data from TDengine 3.0.5+ to InfluxDB 3.0
- Supports tables with multiple fields (tested with 15 voltage channels)
- Automatic timestamp conversion (milliseconds to nanoseconds)
- Configurable date range migration
- Progress logging and monitoring

### Performance
- Achieved ~700,000 records/minute throughput
- Successfully migrated 1.9M records in 2 minutes 40 seconds
- Linear scaling with Spark executors

### Tested Environments
- AWS EMR 6.x
- Apache Spark 3.4.0
- TDengine 3.0.5
- InfluxDB 3.0 (Timestream)

## [Unreleased]

### Planned
- Support for incremental migration
- Automatic schema detection
- Data validation and reconciliation
- Metrics and monitoring dashboard
- Support for more data types
- Compression options for network transfer
