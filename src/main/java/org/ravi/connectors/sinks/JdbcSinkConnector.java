package org.ravi.connectors.sinks;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.ravi.core.api.DataSinkConnector;
import org.ravi.core.config.PipelineConfig;

import java.util.Map;

public class JdbcSinkConnector implements DataSinkConnector {
    @Override
    public void write(Dataset<Row> dataset, PipelineConfig.SinkConfig config) throws Exception {
        Map<String, Object> opts = config.options;
        if (opts == null) throw new IllegalArgumentException("JDBC sink requires options with url and table");
        Object url = opts.get("url");
        Object table = opts.get("table");
        if (url == null || table == null) throw new IllegalArgumentException("JDBC sink requires url and table");

        String mode = config.mode == null ? "overwrite" : config.mode;
        dataset.write().format("jdbc").mode(mode).option("url", url.toString()).option("dbtable", table.toString())
                .option("user", opts.getOrDefault("user", "").toString())
                .option("password", opts.getOrDefault("password", "").toString()).save();
    }
}
