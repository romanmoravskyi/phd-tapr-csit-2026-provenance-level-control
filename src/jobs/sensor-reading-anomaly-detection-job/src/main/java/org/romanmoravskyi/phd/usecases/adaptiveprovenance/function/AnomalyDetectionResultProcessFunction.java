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
            Collection<UrdTuple> detailedProvenance = null;
            SummaryProvenance summaryProvenance = null;

            switch (provenanceLevel) {
                case DETAILED -> detailedProvenance = value.getUrdData().getAggregateListProvenance();
                case SUMMARY -> summaryProvenance = value.getUrdData().getSummaryProvenance();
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
            ctx.output(
                    OutputTags.ANOMALY_ALERT,
                    new AnomalyAlert(alertUID, value.getKey()));
        }

        out.collect(value);
    }
}
