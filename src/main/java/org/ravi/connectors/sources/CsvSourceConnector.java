package org.ravi.connectors.sources;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.ravi.core.api.DataSourceConnector;
import org.ravi.core.config.PipelineConfig;

import java.util.Map;

public class CsvSourceConnector implements DataSourceConnector {
    @Override
    public Dataset<Row> read(SparkSession spark, PipelineConfig.SourceConfig config) throws Exception {
        String path = config.path;
        if (path == null && config.options != null) {
            Object p = config.options.get("path");
            if (p != null) path = p.toString();
        }
        if (path == null) throw new IllegalArgumentException("CSV source missing path for " + config.name);

        Map<String, Object> opts = config.options;
        boolean header = true;
        if (opts != null && opts.containsKey("header")) {
            header = Boolean.parseBoolean(opts.get("header").toString());
        }

        return spark.read().option("header", String.valueOf(header)).option("inferSchema", "true").csv(path);
    }
}
