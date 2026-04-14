Spark ETL Framework (minimal)
=================================

This repository contains a minimal Java-based Spark ETL framework that supports YAML-driven pipelines.

Quickstart (local):

1. Build the project:

   mvn clean package -DskipTests

2. Run locally with spark-submit (Spark must be installed):

   spark-submit --class org.ravi.cli.Main target/spark-etl-1.0-SNAPSHOT.jar --pipeline examples/pipelines/customer_orders.yaml

3. Or run the shaded jar directly (if Spark provided on classpath):

   java -jar target/spark-etl-1.0-SNAPSHOT.jar --pipeline examples/pipelines/customer_orders.yaml

Project structure highlights:
- core.config: YAML parser and config POJOs
- core.engine: PipelineEngine to orchestrate sources, transformations, sinks
- connectors.sources/sinks: pluggable connectors (CSV, Parquet, JDBC)
- transformations: modular transformations (join, filter, aggregation, select)

See `examples/pipelines` for sample pipeline YAMLs.

Running tests
-------------

This project includes unit and integration tests that can run locally using a small Spark local session.

Run all tests:

   mvn test

Run the integration pipeline test only:

   mvn -Dtest=org.ravi.core.engine.PipelineEngineIT test -DfailIfNoTests=false

Notes about JSON sink and Windows (winutils)
-------------------------------------------

To make local test runs portable on Windows developer machines, the JSON sink will automatically
use a driver-side write when Spark is running in local mode (master starts with "local") or when
the sink config sets `forceDriverWrite: true` under `options`.

This avoids requiring a native `winutils.exe` during development. For production/cluster runs the
connector will use Spark's standard DataFrameWriter.json(path) which integrates with Hadoop filesystems.

