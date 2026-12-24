package org.romanmoravskyi.phd.usecases.adaptiveprovenance.job;

import org.romanmoravskyi.phd.common.model.AnomalyAlert;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.AnomalyDetectionProvenanceLog;
import org.apache.flink.util.OutputTag;

public class OutputTags {
    public static final OutputTag<AnomalyAlert> ANOMALY_ALERT = new OutputTag<>("anomaly-alert"){};
    public static final OutputTag<AnomalyDetectionProvenanceLog> DETAILED_PROVENANCE = new OutputTag<>("detailed-provenance"){};
}
