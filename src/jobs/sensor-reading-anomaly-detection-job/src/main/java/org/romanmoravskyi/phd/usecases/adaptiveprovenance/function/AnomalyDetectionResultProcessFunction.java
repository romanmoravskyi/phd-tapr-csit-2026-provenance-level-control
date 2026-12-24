package org.romanmoravskyi.phd.usecases.adaptiveprovenance.function;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.romanmoravskyi.phd.common.model.AnomalyAlert;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.model.SummaryProvenance;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.job.OutputTags;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.AnomalyDetectionProvenanceLog;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

import java.util.Collection;
import java.util.UUID;

public class AnomalyDetectionResultProcessFunction extends ProcessFunction<AnomalyDetectionResult, AnomalyDetectionResult> {

    private transient Counter anomalyCounter;

    @Override
    public void open(Configuration parameters) {
        anomalyCounter = getRuntimeContext().getMetricGroup().counter("anomalyCount");
    }

    @Override
    public void processElement(AnomalyDetectionResult value, Context ctx, Collector<AnomalyDetectionResult> out) {
        long currentTimestamp = System.currentTimeMillis();

        if (value.isAnomalyDetected()) {
            anomalyCounter.inc();

            String alertUID = UUID.randomUUID().toString();

            value.setAlertId(alertUID);

            ProvenanceLevel provenanceLevel = value.getProvenanceLevel();

            // Lineage is the ONLY thing the level governs. NONE => capture nothing, so no lineage document
            // is written; DETAILED/SUMMARY => write the lineage the active strategy collected. Emitting the
            // alert unconditionally (below) keeps the alert stream identical at every level. Between 2026-07-07
            // and 2026-07-15 the code stopped with an error here at NONE. The code of the first article (tag
            // tapr-2026) did not: it stored a document without provenance content.
            if (provenanceLevel != ProvenanceLevel.NONE) {
                Collection<UrdTuple> detailedProvenance = null;
                SummaryProvenance summaryProvenance = null;
                switch (provenanceLevel) {
                    case DETAILED -> detailedProvenance = value.getUrdData().getAggregateListProvenance();
                    case SUMMARY -> summaryProvenance = value.getUrdData().getSummaryProvenance();
                    default -> { /* unreachable: NONE handled above */ }
                }
                ctx.output(
                        OutputTags.DETAILED_PROVENANCE,
                        new AnomalyDetectionProvenanceLog(
                                alertUID,
                                value.getKey(),
                                currentTimestamp,
                                provenanceLevel,
                                summaryProvenance,
                                detailedProvenance));
            }

            // The business output. Emitted at EVERY level, NONE included - this is the invariance guarantee.
            ctx.output(
                    OutputTags.ANOMALY_ALERT,
                    new AnomalyAlert(alertUID, value.getKey()));
        }

        out.collect(value);
    }
}
