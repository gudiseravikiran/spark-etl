package org.ravi.core.engine;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.ravi.connectors.sinks.CsvSinkConnector;
import org.ravi.connectors.sinks.ParquetSinkConnector;
import org.ravi.connectors.sinks.JsonSinkConnector;
import org.ravi.connectors.sources.CsvSourceConnector;
import org.ravi.connectors.sources.JdbcSourceConnector;
import org.ravi.connectors.sources.ParquetSourceConnector;
import org.ravi.core.api.DataSinkConnector;
import org.ravi.core.api.DataSourceConnector;
import org.ravi.core.api.Transformation;
import org.ravi.core.config.PipelineConfig;
import org.ravi.core.config.YamlPipelineParser;
import org.ravi.transformations.AggregationTransformation;
import org.ravi.transformations.FilterTransformation;
import org.ravi.transformations.JoinTransformation;
import org.ravi.transformations.SelectTransformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class PipelineEngine {
    private static final Logger LOG = LoggerFactory.getLogger(PipelineEngine.class);

    private final SparkSession spark;

    public PipelineEngine(SparkSession spark) {
        this.spark = spark;
    }

    public void run(String pipelineYamlPath) throws Exception {
        YamlPipelineParser parser = new YamlPipelineParser();
        PipelineConfig pipeline = parser.parse(pipelineYamlPath);
        if (pipeline == null) throw new IllegalArgumentException("Failed to parse pipeline");

        LOG.info("Parsed pipeline: {}", pipeline.name);

        Map<String, Dataset<Row>> datasets = new HashMap<>();

        // Load sources
        if (pipeline.sources != null) {
            for (PipelineConfig.SourceConfig s : pipeline.sources) {
                LOG.info("Loading source: {} type={}", s.name, s.type);
                DataSourceConnector connector = createSourceConnector(s.type);
                Dataset<Row> df = connector.read(spark, s);
                datasets.put(s.name, df);
                LOG.info("Loaded source {} with {} rows", s.name, df.count());
            }
        }

        // Execute transformations
        if (pipeline.transformations != null) {
            for (PipelineConfig.TransformationConfig t : pipeline.transformations) {
                LOG.info("Applying transformation: {}", t.type);
                Transformation tr = createTransformation(t.type);
                Dataset<Row> out = tr.apply(datasets, t);
                if (t.output != null) {
                    datasets.put(t.output, out);
                }
                LOG.info("Transformation {} produced {} rows", t.type, out.count());
            }
        }

        // Write targets
        if (pipeline.targets != null) {
            for (PipelineConfig.SinkConfig sink : pipeline.targets) {
                LOG.info("Writing target: {} type={}", sink.name, sink.type);
                DataSinkConnector sinkConnector = createSinkConnector(sink.type);
                Dataset<Row> toWrite = datasets.get(sink.input);
                if (toWrite == null) throw new IllegalArgumentException("Sink input not found: " + sink.input);
                sinkConnector.write(toWrite, sink);
                LOG.info("Wrote target {}", sink.name);
            }
        }
    }

    private DataSourceConnector createSourceConnector(String type) {
        if (type == null) throw new IllegalArgumentException("Source type is null");
        switch (type.toLowerCase()) {
            case "csv":
                return new CsvSourceConnector();
            case "parquet":
                return new ParquetSourceConnector();
            case "jdbc":
                return new JdbcSourceConnector();
            default:
                throw new IllegalArgumentException("Unsupported source type: " + type);
        }
    }

    private DataSinkConnector createSinkConnector(String type) {
        if (type == null) throw new IllegalArgumentException("Sink type is null");
        switch (type.toLowerCase()) {
            case "parquet":
                return new ParquetSinkConnector();
            case "csv":
                return new CsvSinkConnector();
            case "json":
                return new JsonSinkConnector();
            case "jdbc":
                return new org.ravi.connectors.sinks.JdbcSinkConnector();
            default:
                throw new IllegalArgumentException("Unsupported sink type: " + type);
        }
    }

    private Transformation createTransformation(String type) {
        if (type == null) throw new IllegalArgumentException("Transformation type is null");
        switch (type.toLowerCase()) {
            case "filter":
                return new FilterTransformation();
            case "join":
                return new JoinTransformation();
            case "aggregation":
            case "aggregate":
                return new AggregationTransformation();
            case "select":
                return new SelectTransformation();
            case "union":
                return new org.ravi.transformations.UnionTransformation();
            case "dedup":
            case "deduplication":
                return new org.ravi.transformations.DedupTransformation();
            case "enrichment":
            case "enrich":
                return new org.ravi.transformations.EnrichmentTransformation();
            default:
                throw new IllegalArgumentException("Unsupported transformation type: " + type);
        }
    }
}
