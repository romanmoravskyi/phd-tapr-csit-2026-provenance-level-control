package org.romanmoravskyi.phd.usecases.noprovenance.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Setter
@Getter
@AllArgsConstructor
@NoArgsConstructor
public class AnomalyDetectionResult {

    private String sensorId;
    private long maxTimestamp;
    private long minTimestamp;
    private double average;
    private double min;
    private double max;
    private boolean anomalyDetected;
    private String alertId;
}

