package org.ravi.core.api;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.ravi.core.config.PipelineConfig;

public interface DataSourceConnector {
    Dataset<Row> read(SparkSession spark, PipelineConfig.SourceConfig config) throws Exception;
}
