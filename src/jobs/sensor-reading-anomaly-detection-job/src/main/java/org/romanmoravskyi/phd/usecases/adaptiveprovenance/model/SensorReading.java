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
 * Based on interfaces of Ananke/GeneaLog (https://github.com/dmpalyvos/ananke), Apache License 2.0; modified.
 */
package org.romanmoravskyi.phd.usecases.adaptiveprovenance.model;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.provenance.tuple.BaseTuple;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.model.UrdData;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;

@Getter
@Setter
public class SensorReading extends BaseTuple implements UrdTuple {

    private double value;
    private UrdData urdData;

    public SensorReading(String sensorId, long timestamp, long stimulus, double value) {
        super(timestamp, stimulus, sensorId, ProvenanceLevel.DETAILED);
        this.value = value;
    }

    @Override
    public void initUrd(UrdTupleType tupleType) {
        urdData = new UrdData();
        urdData.init(tupleType);
    }
}
