package org.romanmoravskyi.phd.usecases.adaptiveprovenance.function;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.provenance.AdaptiveGenealogAccumulator;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.provenance.AdaptiveProvenanceAggregateStrategy;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.SensorReading;

@Getter
@Setter
public class SensorReadingAnomalyAccumulator extends AdaptiveGenealogAccumulator<SensorReading, AnomalyDetectionResult> {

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
    private ProvenanceLevel provenanceLevel;

    public SensorReadingAnomalyAccumulator(AdaptiveProvenanceAggregateStrategy strategy) {
        super(strategy);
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
            provenanceLevel = tuple.getProvenanceLevel();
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
        return new AnomalyDetectionResult(this);
    }

    private boolean isAnomalyDetected(SensorReading value) {
        return Math.abs(value.getValue() - average) > BASE_THRESHOLD;
    }
}
