package org.ravi.core.config;

import java.util.List;
import java.util.Map;

public class PipelineConfig {
    public String name;
    public List<SourceConfig> sources;
    public List<TransformationConfig> transformations;
    public List<SinkConfig> targets;

    public static class SourceConfig {
        public String name;
        public String type;
        public String path;
        public Map<String, Object> options;
        public Map<String, String> jdbcOptions; // optional convenience
    }

    public static class TransformationConfig {
        public String type;
        public String input; // single input name
        public String left; // for join
        public String right; // for join
        public String joinType;
        public String condition; // SQL style condition
        public String output; // output dataset name
        public List<String> groupBy;
        public Map<String, String> metrics; // alias: expr, e.g., total_sales: sum(amount)
        public List<String> inputs; // for union etc.
        public List<String> selectColumns; // for select
        public Map<String, String> enrichments; // newcol: expr
    }

    public static class SinkConfig {
        public String name;
        public String input;
        public String type;
        public String path;
        public String mode; // append/overwrite
        public List<String> partitionBy;
        public Map<String, Object> options;
    }
}
