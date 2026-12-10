package com.yourco.beam.runner.report;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.yourco.beam.model.email.ReportEmailConfig;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Which of the written files an email attaches. */
class AttachableOutputsTest {

    private static ReportOutputSinkRouter.OutputResult file(String name, String outputName) {
        return new ReportOutputSinkRouter.OutputResult("gs://b/" + name, name, "text/csv", null, true, outputName);
    }

    private static final List<ReportOutputSinkRouter.OutputResult> WRITTEN = List.of(
        file("matched.csv", "matched"), file("unmatched_db.csv", "unmatched_db"), file("unnamed.csv", null),
        new ReportOutputSinkRouter.OutputResult("proj.ds.t", null, null, null, false, "bq_copy"));   // BQ sink: never a file

    private static List<String> names(ReportEmailConfig e) {
        return ReportPipelineFactory.attachable(WRITTEN, e).stream()
            .map(ReportOutputSinkRouter.OutputResult::fileName).toList();
    }

    private static ReportEmailConfig email(boolean all, List<String> names) {
        return new ReportEmailConfig(List.of("a@x.com"), null, "s", "b", null, false, all, names);
    }

    @Test
    void trueAttachesEveryWrittenFileFalseNone() {
        assertEquals(List.of("matched.csv", "unmatched_db.csv", "unnamed.csv"), names(email(true, null)));
        assertEquals(List.of(), names(email(false, null)));
    }

    @Test
    void aNameListAttachesOnlyThoseOutputs() {
        assertEquals(List.of("matched.csv"), names(email(true, List.of("matched"))));
        assertEquals(List.of("matched.csv", "unmatched_db.csv"),
            names(email(true, List.of("matched", "unmatched_db"))));
        assertEquals(List.of(), names(email(true, List.of("bq_copy"))));      // not a file
        assertEquals(List.of(), names(email(true, List.of())));
    }

    @Test
    void anOutputSkippedAsEmptyIsSimplyNotThere() {
        List<ReportOutputSinkRouter.OutputResult> only = List.of(file("matched.csv", "matched"));
        ReportEmailConfig breakEmail = email(true, List.of("matched", "unmatched_db"));
        assertEquals(List.of("matched.csv"), ReportPipelineFactory.attachable(only, breakEmail).stream()
            .map(ReportOutputSinkRouter.OutputResult::fileName).toList());
    }
}
