# etl-prototype

PoC of an end-to-end ETL pipeline on AWS: Kinesis Data Stream + Kinesis Firehose + Glue (batch and streaming) + Glue Data Catalog + Athena. Python producer simulates stock ticker data; both Iceberg and Parquet+projection storage modes coexist for side-by-side comparison.

Work in progress.

## License

This repo is released under the MIT license. See [LICENSE](LICENSE) for details.
