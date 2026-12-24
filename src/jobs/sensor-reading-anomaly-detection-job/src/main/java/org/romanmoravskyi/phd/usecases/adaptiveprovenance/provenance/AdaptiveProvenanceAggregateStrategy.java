package org.romanmoravskyi.phd.usecases.adaptiveprovenance.provenance;

import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.strategy.ListAggregateStrategy;
import org.romanmoravskyi.phd.provenance.strategy.NoProvenanceAggregateStrategy;
import org.romanmoravskyi.phd.provenance.strategy.ProvenanceAggregateStrategy;
import org.romanmoravskyi.phd.provenance.strategy.SummaryAggregateStrategy;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;

import java.util.Iterator;

public class AdaptiveProvenanceAggregateStrategy implements ProvenanceAggregateStrategy {

    private ProvenanceAggregateStrategy provenanceAggregateStrategy;

    public void initialize(ProvenanceLevel provenanceLevel) {
        if (isInitialized()) {
            throw new IllegalStateException("AdaptiveProvenanceAggregateStrategy is already initialized");
        }

        provenanceAggregateStrategy = getProvenanceAggregateStrategy(provenanceLevel);
    }

    public <T extends UrdTuple> void addWindowProvenance(T tuple) {
        this.validateState();
        this.provenanceAggregateStrategy.addWindowProvenance(tuple);
    }

    public <T extends UrdTuple> void annotateWindowResult(T tuple) {
        this.validateState();
        this.provenanceAggregateStrategy.annotateWindowResult(tuple);
    }

    public <T extends UrdTuple> Iterator<UrdTuple> provenanceIterator(T tuple) {
        this.validateState();
        return provenanceAggregateStrategy.provenanceIterator(tuple);
    }

    public boolean isInitialized() {
        return provenanceAggregateStrategy != null;
    }

    private void validateState() {
        if (provenanceAggregateStrategy == null) {
            throw new IllegalStateException("AdaptiveProvenanceAggregateStrategy is not initialized");
        }
    }

    private ProvenanceAggregateStrategy getProvenanceAggregateStrategy(ProvenanceLevel provenanceLevel) {
        return switch (provenanceLevel) {
            case DETAILED -> new ListAggregateStrategy();
            case SUMMARY -> new SummaryAggregateStrategy();
            case NONE -> new NoProvenanceAggregateStrategy();
        };
    }
}
