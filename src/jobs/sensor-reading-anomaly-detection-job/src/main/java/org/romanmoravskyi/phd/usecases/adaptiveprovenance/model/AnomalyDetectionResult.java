package org.romanmoravskyi.phd.usecases.adaptiveprovenance.model;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.provenance.tuple.BaseTuple;
import org.romanmoravskyi.phd.provenance.model.UrdData;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.function.SensorReadingAnomalyAccumulator;

@Setter
@Getter
public class AnomalyDetectionResult extends BaseTuple implements UrdTuple {

    private double average;
    private double min;
    private double max;
    private boolean anomalyDetected;
    private long minTimestamp;
    private long maxTimestamp;
    private String alertId;
    private UrdData urdData;

    public AnomalyDetectionResult(SensorReadingAnomalyAccumulator accumulator) {
        super(accumulator.getMaxTimestamp(), accumulator.getStimulus(), accumulator.getKey(), accumulator.getProvenanceLevel());

        this.average = accumulator.getAverage();
        this.min = accumulator.getMin();
        this.max = accumulator.getMax();
        this.anomalyDetected = accumulator.isAnomalyDetected();
        this.minTimestamp = accumulator.getMinTimestamp();
        this.maxTimestamp = accumulator.getMaxTimestamp();
        this.provenanceLevel = accumulator.getProvenanceLevel();
        this.alertId = null;
    }

    @Override
    public void initUrd(UrdTupleType tupleType) {
        urdData = new UrdData();
        urdData.init(tupleType);
    }
}
