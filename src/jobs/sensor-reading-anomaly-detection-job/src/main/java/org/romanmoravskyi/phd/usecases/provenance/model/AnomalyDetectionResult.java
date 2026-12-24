package org.romanmoravskyi.phd.usecases.provenance.model;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.model.UrdData;
import org.romanmoravskyi.phd.provenance.tuple.BaseTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;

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

    public AnomalyDetectionResult(
            String key,
            double average,
            double min,
            double max,
            boolean anomalyDetected,
            long minTimestamp,
            long maxTimestamp,
            long stimulus,
            String alertId) {
        super(maxTimestamp, stimulus, key, ProvenanceLevel.DETAILED);

        this.average = average;
        this.min = min;
        this.max = max;
        this.anomalyDetected = anomalyDetected;
        this.minTimestamp = minTimestamp;
        this.maxTimestamp = maxTimestamp;
        this.alertId = alertId;
    }

    @Override
    public void initUrd(UrdTupleType tupleType) {
        urdData = new UrdData();
        urdData.init(tupleType);
    }
}
