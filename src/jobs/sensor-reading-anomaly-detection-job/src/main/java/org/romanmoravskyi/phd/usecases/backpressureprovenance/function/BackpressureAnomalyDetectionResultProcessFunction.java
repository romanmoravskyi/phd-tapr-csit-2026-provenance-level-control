package org.romanmoravskyi.phd.usecases.backpressureprovenance.function;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.common.model.AnomalyAlert;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.model.SummaryProvenance;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.job.OutputTags;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.AnomalyDetectionProvenanceLog;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.AnomalyDetectionResult;

import java.util.Collection;
import java.util.UUID;

/**
 * Sends the alert and stores the provenance of an anomaly, for the backpressure controller's job.
 *
 * <p>The alert is the business output and is the same at every provenance level. The level decides only
 * what is stored as provenance. At {@link ProvenanceLevel#NONE} the alert is sent and no provenance is
 * stored.
 *
 * <p>This is a copy of {@code adaptiveprovenance.AnomalyDetectionResultProcessFunction}. Between 2026-07-07
 * and 2026-07-15 that function stopped with an error when an anomaly was found at level {@code NONE}. The
 * code of the first article (tag {@code tapr-2026}) did not.
 */
public class BackpressureAnomalyDetectionResultProcessFunction
        extends ProcessFunction<AnomalyDetectionResult, AnomalyDetectionResult> {

    private transient Counter anomalyCounter;

    @Override
    public void open(Configuration parameters) {
        anomalyCounter = getRuntimeContext().getMetricGroup().counter("anomalyCount");
    }

    @Override
    public void processElement(AnomalyDetectionResult value, Context ctx, Collector<AnomalyDetectionResult> out) {
        if (value.isAnomalyDetected()) {
            anomalyCounter.inc();

            String alertUID = UUID.randomUUID().toString();
            value.setAlertId(alertUID);

            ProvenanceLevel provenanceLevel = value.getProvenanceLevel();

            // Lineage is the ONLY thing the level governs. NONE => capture nothing, so no lineage document
            // is written; DETAILED/SUMMARY => write the lineage the active strategy collected.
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
                                System.currentTimeMillis(),
                                provenanceLevel,
                                summaryProvenance,
                                detailedProvenance));
            }

            // The business output. Emitted at EVERY level, NONE included - this is the invariance guarantee.
            ctx.output(OutputTags.ANOMALY_ALERT, new AnomalyAlert(alertUID, value.getKey()));
        }

        out.collect(value);
    }
}
