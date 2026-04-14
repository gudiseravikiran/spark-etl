package org.ravi.connectors.sources;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.ravi.core.api.DataSourceConnector;
import org.ravi.core.config.PipelineConfig;

import java.util.HashMap;
import java.util.Map;

public class JdbcSourceConnector implements DataSourceConnector {
    @Override
    public Dataset<Row> read(SparkSession spark, PipelineConfig.SourceConfig config) throws Exception {
        Map<String, String> opts = new HashMap<>();
        if (config.jdbcOptions != null) {
            opts.putAll(config.jdbcOptions);
        }
        if (config.options != null) {
            for (Map.Entry<String, Object> e : config.options.entrySet()) {
                opts.put(e.getKey(), e.getValue().toString());
            }
        }

        String url = opts.get("url");
        String table = opts.get("table");
        if (url == null || table == null) throw new IllegalArgumentException("JDBC source requires url and table for " + config.name);

        return spark.read().format("jdbc").option("url", url).option("dbtable", table)
                .option("user", opts.getOrDefault("user", ""))
                .option("password", opts.getOrDefault("password", "")).load();
    }
}
