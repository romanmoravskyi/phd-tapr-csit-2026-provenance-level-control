package org.romanmoravskyi.phd.usecases.provenance.function;

import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.common.model.AnomalyAlert;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.usecases.provenance.job.OutputTags;
import org.romanmoravskyi.phd.usecases.provenance.model.AnomalyDetectionProvenanceLog;
import org.romanmoravskyi.phd.usecases.provenance.model.AnomalyDetectionResult;

import java.util.Collection;
import java.util.UUID;

public class AnomalyDetectionResultProcessFunction extends ProcessFunction<AnomalyDetectionResult, AnomalyDetectionResult> {

    @Override
    public void processElement(AnomalyDetectionResult value, Context ctx, Collector<AnomalyDetectionResult> out) {
        long currentTimestamp = System.currentTimeMillis();

        if (value.isAnomalyDetected()) {
            String alertUID = UUID.randomUUID().toString();

            value.setAlertId(alertUID);

            Collection<UrdTuple> provenance = value.getUrdData().getAggregateListProvenance();

            ctx.output(
                    OutputTags.DETAILED_PROVENANCE,
                    new AnomalyDetectionProvenanceLog(alertUID, value.getKey(), currentTimestamp, provenance));
            ctx.output(
                    OutputTags.ANOMALY_ALERT,
                    new AnomalyAlert(alertUID, value.getKey()));
        }

        out.collect(value);
    }
}
