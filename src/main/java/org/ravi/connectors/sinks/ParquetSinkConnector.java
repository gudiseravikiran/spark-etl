package org.ravi.connectors.sinks;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.ravi.core.api.DataSinkConnector;
import org.ravi.core.config.PipelineConfig;

import java.util.List;

public class ParquetSinkConnector implements DataSinkConnector {
    @Override
    public void write(Dataset<Row> dataset, PipelineConfig.SinkConfig config) throws Exception {
        String path = config.path;
        if (path == null && config.options != null) {
            Object p = config.options.get("path");
            if (p != null) path = p.toString();
        }
        if (path == null) throw new IllegalArgumentException("Parquet sink missing path for " + config.name);

        String mode = config.mode == null ? "overwrite" : config.mode;
        if (config.partitionBy != null && !config.partitionBy.isEmpty()) {
            String[] parts = config.partitionBy.toArray(new String[0]);
            dataset.write().mode(mode).partitionBy(parts).parquet(path);
        } else {
            dataset.write().mode(mode).parquet(path);
        }
    }
}
