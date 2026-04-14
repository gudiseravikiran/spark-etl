package org.ravi.core.config;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class YamlPipelineParserTest {

    @Test
    public void testParseLocalPipeline() throws Exception {
        YamlPipelineParser p = new YamlPipelineParser();
        PipelineConfig cfg = p.parse("examples/pipelines/local_customer_orders.yaml");
        assertNotNull(cfg);
        assertEquals("local_customer_order_pipeline", cfg.name);
        assertNotNull(cfg.sources);
        assertEquals(2, cfg.sources.size());
    }
}
