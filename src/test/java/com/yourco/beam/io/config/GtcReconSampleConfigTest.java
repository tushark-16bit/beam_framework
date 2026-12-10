package com.yourco.beam.io.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.yourco.beam.model.report.ReportConfig;
import com.yourco.beam.model.report.ReportOutputConfig;
import com.yourco.beam.model.report.ReportTransformStep;
import com.yourco.beam.model.report.ReportValidation;
import com.yourco.beam.options.FrameworkOptions;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.junit.jupiter.api.Test;

/**
 * The shipped sample report config (docs/examples/gtc_fx_collateral_recon_report.json) must load through
 * the real report-config parser, and every {alias} its SQL uses must exist at that point in the chain.
 */
class GtcReconSampleConfigTest {

    private static final Path SAMPLE = Path.of("docs/examples/gtc_fx_collateral_recon_report.json");
    private static final Pattern TOKEN = Pattern.compile("\\{([A-Za-z_][A-Za-z0-9_]*)\\}");
    /** Tokens resolved by something other than the alias registry. */
    private static final Set<String> STANDARD = Set.of("periodStart", "periodEnd", "periodId", "runDate", "actual", "expected");

    private static ReportConfig load() throws Exception {
        FrameworkOptions options = PipelineOptionsFactory.as(FrameworkOptions.class);
        options.setProject("p");
        BigQueryReportRepository repo = new BigQueryReportRepository(null, options);
        return repo.parseReportConfig(Files.readString(SAMPLE), "GTC_Daily_FX_Collateral_Recon", "eod", 20261208);
    }

    @Test
    void sampleLoadsThroughTheRealParser() throws Exception {
        ReportConfig c = load();
        assertEquals(2, c.datasources.size());
        assertEquals(3, c.transformSteps.size());
        assertEquals(3, c.outputConfigs.size());
        assertEquals(5, c.validations.size());
        assertEquals(2, c.emailRules.size());
        assertEquals(2, c.emailTemplates.size());
        assertEquals(2, c.dateParams.size());
        assertTrue(c.runScheduleConfig.hasSchedule());
        // outputs carry their own query and a name; ok attaches only the matched file, break all three
        assertEquals(java.util.List.of("matched", "unmatched_file", "unmatched_db"),
            c.outputConfigs.stream().map(o -> o.name).toList());
        assertTrue(c.outputConfigs.stream().allMatch(o -> o.query != null && o.inputAlias == null));
        assertEquals(java.util.List.of("matched"), c.emailTemplates.get("ok").attachOutputNames);
        assertEquals(3, c.emailTemplates.get("break").attachOutputNames.size());
        // only the exception outputs are skipped when empty; the matched file is always written
        assertFalse(c.outputConfigs.get(0).skipIfEmpty);
        assertTrue(c.outputConfigs.get(1).skipIfEmpty && c.outputConfigs.get(2).skipIfEmpty);
        // the two exception checks warn; matched + duplicate-key checks fail the report
        assertEquals(ReportValidation.Severity.FAIL, c.validations.get(0).severity);
        assertEquals(ReportValidation.Severity.WARN, c.validations.get(1).severity);
        assertEquals(ReportValidation.Severity.WARN, c.validations.get(2).severity);
        assertEquals(ReportValidation.Severity.FAIL, c.validations.get(4).severity);
        assertNotNull(c.emailTemplates.get("break"));
        assertTrue(c.emailTemplates.get("break").attachOutputs);
        assertTrue(c.emailTemplates.get("ok").attachOutputs);
    }

    @Test
    void everyAliasUsedExistsWhereItIsUsed() throws Exception {
        ReportConfig c = load();
        Set<String> aliases = new HashSet<>();
        c.datasources.forEach(d -> aliases.add(d.transformAlias));
        for (ReportTransformStep s : c.transformSteps) {
            assertAliases(s.queryTemplate, aliases, "step " + s.stepName);
            aliases.add(s.outputAlias);
        }
        for (ReportOutputConfig o : c.outputConfigs) {
            if (o.query != null) {
                assertAliases(o.query, aliases, "output " + o.name);
            } else {
                assertTrue(aliases.contains(o.inputAlias), "output alias " + o.inputAlias);
            }
        }
        for (ReportValidation v : c.validations) {
            assertAliases(v.query, aliases, "validation " + v.name);
        }
    }

    private static void assertAliases(String sql, Set<String> known, String where) {
        Matcher m = TOKEN.matcher(sql);
        while (m.find()) {
            String t = m.group(1);
            assertTrue(known.contains(t) || STANDARD.contains(t), where + " uses unknown {" + t + "}");
        }
    }
}
