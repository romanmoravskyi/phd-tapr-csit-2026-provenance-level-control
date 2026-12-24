package org.romanmoravskyi.phd.usecases.noprovenance.function;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.common.model.SensorReadingRawData;
import org.romanmoravskyi.phd.usecases.noprovenance.model.AnomalyDetectionResult;

@Getter
@Setter
public class SensorReadingAnomalyAccumulator {

    private static final double BASE_THRESHOLD = 5.0;

    // Dynamic threshold, initially set to base value.
    private double threshold = BASE_THRESHOLD;

    private String sensorId;
    private int count;
    private double average;
    private double min;
    private double max;
    private boolean anomalyDetected;
    private long stimulus;
    private long maxTimestamp;
    private long minTimestamp;

    // For incremental variance calculation using Welford's algorithm:
    // Sum of squares of differences from the current mean
    private double m2;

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
            m2 = 0.0;
        } else {
            // Incrementally update statistics:
            count++;

            // Update average and variance using Welford's algorithm
            double delta = tuple.getValue() - average;
            average += delta / count;
            double delta2 = tuple.getValue() - average;
            m2 += delta * delta2;

            min = Math.min(min, tuple.getValue());
            max = Math.max(max, tuple.getValue());
            maxTimestamp = Math.max(maxTimestamp, tuple.getTimestamp());
        }

        // Update dynamic threshold based on variance
        updateThreshold();

        // Check if the new value is anomalous based on the dynamic threshold
        anomalyDetected = isAnomalyDetected(tuple);
    }

    protected AnomalyDetectionResult getAggregatedResult() {
        return new AnomalyDetectionResult(sensorId, minTimestamp, maxTimestamp, average, min, max, anomalyDetected, null);
    }

    private boolean isAnomalyDetected(SensorReadingRawData value) {
        return Math.abs(value.getValue() - average) > threshold;
    }

    private void updateThreshold() {
        if (count > 1) {
            double variance = m2 / (count - 1);
            double stdDev = Math.sqrt(variance);
            threshold = BASE_THRESHOLD + stdDev;
        }
    }
}
