package org.ravi.connectors.sinks;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.ravi.core.api.DataSinkConnector;
import org.ravi.core.config.PipelineConfig;

public class CsvSinkConnector implements DataSinkConnector {
    @Override
    public void write(Dataset<Row> dataset, PipelineConfig.SinkConfig config) throws Exception {
        String path = config.path;
        if (path == null && config.options != null) {
            Object p = config.options.get("path");
            if (p != null) path = p.toString();
        }
        if (path == null) throw new IllegalArgumentException("CSV sink missing path for " + config.name);

        String mode = config.mode == null ? "overwrite" : config.mode;
        dataset.write().mode(mode).option("header", "true").csv(path);
    }
}
