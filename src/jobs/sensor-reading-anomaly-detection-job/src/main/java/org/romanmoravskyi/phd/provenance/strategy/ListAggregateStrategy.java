/*
 * Copyright 2026 Roman Moravskyi
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * Derived from Ananke/GeneaLog (https://github.com/dmpalyvos/ananke), Apache License 2.0; modified.
 */
package org.romanmoravskyi.phd.provenance.strategy;

import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public class ListAggregateStrategy implements ProvenanceAggregateStrategy {
    private final List<UrdTuple> provenance = new ArrayList<>();

    public <T extends UrdTuple> void addWindowProvenance(T tuple) {
        this.provenance.add(tuple);
    }

    public <T extends UrdTuple> void annotateWindowResult(T tuple) {
        tuple.initUrd(UrdTupleType.AGGREGATE);
        tuple.getUrdData().setAggregateListProvenance(this.provenance);
    }

    public <T extends UrdTuple> Iterator<UrdTuple> provenanceIterator(T tuple) {
        return tuple.getUrdData().getAggregateListProvenance().iterator();
    }
}
