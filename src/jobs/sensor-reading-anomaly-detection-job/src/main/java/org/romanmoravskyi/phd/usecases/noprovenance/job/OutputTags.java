package org.romanmoravskyi.phd.usecases.noprovenance.job;

import org.apache.flink.util.OutputTag;
import org.romanmoravskyi.phd.common.model.AnomalyAlert;

public class OutputTags {
    public static final OutputTag<AnomalyAlert> ANOMALY_ALERT = new OutputTag<>("anomaly-alert"){};
}
