package org.romanmoravskyi.phd.usecases.provenance.job;

import org.apache.flink.util.OutputTag;
import org.romanmoravskyi.phd.common.model.AnomalyAlert;
import org.romanmoravskyi.phd.usecases.provenance.model.AnomalyDetectionProvenanceLog;

public class OutputTags {
    public static final OutputTag<AnomalyAlert> ANOMALY_ALERT = new OutputTag<>("anomaly-alert"){};
    public static final OutputTag<AnomalyDetectionProvenanceLog> DETAILED_PROVENANCE = new OutputTag<>("detailed-provenance"){};
}
