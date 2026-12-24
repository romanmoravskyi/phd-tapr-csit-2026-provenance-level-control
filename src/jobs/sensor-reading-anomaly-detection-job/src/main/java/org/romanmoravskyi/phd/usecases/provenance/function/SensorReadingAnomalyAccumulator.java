package org.romanmoravskyi.phd.usecases.provenance.function;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.provenance.UrdAccumulator;
import org.romanmoravskyi.phd.provenance.strategy.ProvenanceAggregateStrategy;
import org.romanmoravskyi.phd.usecases.provenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.usecases.provenance.model.SensorReading;

import java.util.function.Supplier;

@Getter
@Setter
public class SensorReadingAnomalyAccumulator extends UrdAccumulator<SensorReading, AnomalyDetectionResult> {

    private static final double BASE_THRESHOLD = 5.0;

    private String key;
    private int count;
    private double average;
    private double min;
    private double max;
    private boolean anomalyDetected;
    private long stimulus;
    private long maxTimestamp;
    private long minTimestamp;

    public SensorReadingAnomalyAccumulator(Supplier<ProvenanceAggregateStrategy> strategySupplier) {
        super(strategySupplier);
    }

    @Override
    protected void doAdd(SensorReading tuple) {
        if (key == null) {
            key = tuple.getKey();
            count = 1;
            average = tuple.getValue();
            min = tuple.getValue();
            max = tuple.getValue();
            anomalyDetected = false;
            stimulus = tuple.getTimestamp();
            minTimestamp = tuple.getTimestamp();
            maxTimestamp = tuple.getTimestamp();
        } else {
            count++;
            average += (tuple.getValue() - average) / count;
            min = Math.min(min, tuple.getValue());
            max = Math.max(max, tuple.getValue());
            stimulus = Math.max(stimulus, tuple.getStimulus());
            maxTimestamp = Math.max(maxTimestamp, tuple.getTimestamp());
        }

        anomalyDetected = isAnomalyDetected(tuple);
    }

    @Override
    protected AnomalyDetectionResult doGetAggregatedResult() {
        return new AnomalyDetectionResult(key, average, min, max, anomalyDetected, minTimestamp, maxTimestamp, stimulus, null);
    }

    private boolean isAnomalyDetected(SensorReading value) {
        return Math.abs(value.getValue() - average) > BASE_THRESHOLD;
    }
}
