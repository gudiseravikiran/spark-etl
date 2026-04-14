package org.ravi.core.api;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.ravi.core.config.PipelineConfig;

public interface DataSinkConnector {
    void write(Dataset<Row> dataset, PipelineConfig.SinkConfig config) throws Exception;
}
