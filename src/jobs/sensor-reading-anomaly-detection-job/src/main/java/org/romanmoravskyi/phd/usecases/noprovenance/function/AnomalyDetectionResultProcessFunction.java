package org.romanmoravskyi.phd.usecases.noprovenance.function;

import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.common.model.AnomalyAlert;
import org.romanmoravskyi.phd.usecases.noprovenance.job.OutputTags;
import org.romanmoravskyi.phd.usecases.noprovenance.model.AnomalyDetectionResult;

import java.util.UUID;

public class AnomalyDetectionResultProcessFunction extends ProcessFunction<AnomalyDetectionResult, AnomalyDetectionResult> {

    @Override
    public void processElement(AnomalyDetectionResult value, Context ctx, Collector<AnomalyDetectionResult> out) {

        if (value.isAnomalyDetected()) {
            String alertUID = UUID.randomUUID().toString();

            value.setAlertId(alertUID);

            ctx.output(OutputTags.ANOMALY_ALERT, new AnomalyAlert(alertUID, value.getSensorId()));
        }

        out.collect(value);
    }
}
