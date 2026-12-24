package org.romanmoravskyi.phd.usecases.noprovenance.function;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.common.model.SensorReadingRawData;
import org.romanmoravskyi.phd.usecases.noprovenance.model.AnomalyDetectionResult;

@Getter
@Setter
public class SensorReadingAnomalyAccumulator {

    private static final double BASE_THRESHOLD = 5.0;

    private String sensorId;
    private int count;
    private double average;
    private double min;
    private double max;
    private boolean anomalyDetected;
    private long stimulus;
    private long maxTimestamp;
    private long minTimestamp;

    protected void add(SensorReadingRawData tuple) {
        if (sensorId == null) {
            sensorId = tuple.getSensorId();
            count = 1;
            average = tuple.getValue();
            min = tuple.getValue();
            max = tuple.getValue();
            anomalyDetected = false;
            stimulus = tuple.getTimestamp();
            minTimestamp = tuple.getTimestamp();
            maxTimestamp = tuple.getTimestamp();
        } else {
            // Incrementally update statistics:
            count++;
            average += (tuple.getValue() - average) / count;
            min = Math.min(min, tuple.getValue());
            max = Math.max(max, tuple.getValue());
            maxTimestamp = Math.max(maxTimestamp, tuple.getTimestamp());
        }

        anomalyDetected = isAnomalyDetected(tuple);
    }

    protected AnomalyDetectionResult getAggregatedResult() {
        return new AnomalyDetectionResult(sensorId, minTimestamp, maxTimestamp, average, min, max, anomalyDetected, null);
    }

    private boolean isAnomalyDetected(SensorReadingRawData value) {
        return Math.abs(value.getValue() - average) > BASE_THRESHOLD;
    }
}
