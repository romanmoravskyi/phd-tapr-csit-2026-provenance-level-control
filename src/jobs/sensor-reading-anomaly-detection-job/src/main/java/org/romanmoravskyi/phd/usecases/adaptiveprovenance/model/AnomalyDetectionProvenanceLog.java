package org.romanmoravskyi.phd.usecases.adaptiveprovenance.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.model.SummaryProvenance;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;

import java.util.Collection;

@Setter
@Getter
@NoArgsConstructor
@AllArgsConstructor
public class AnomalyDetectionProvenanceLog {
    private String alertId;
    private String sensorId;
    private long timestamp;
    private ProvenanceLevel provenanceLevel;
    private SummaryProvenance summaryProvenance;
    private Collection<UrdTuple> detailedProvenance;
}
