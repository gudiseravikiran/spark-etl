package org.ravi.core.api;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.ravi.core.config.PipelineConfig;

import java.util.Map;

public interface Transformation {
    Dataset<Row> apply(Map<String, Dataset<Row>> inputs, PipelineConfig.TransformationConfig config) throws Exception;
}
