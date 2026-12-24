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
package org.romanmoravskyi.phd.usecases.adaptiveprovenance.function;

import org.romanmoravskyi.phd.usecases.adaptiveprovenance.provenance.AdaptiveProvenanceAggregateStrategy;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.SensorReading;
import org.apache.flink.api.common.functions.AggregateFunction;

public class SensorReadingAnomalyDetectionAggregateFunction
        implements AggregateFunction<SensorReading, SensorReadingAnomalyAccumulator, AnomalyDetectionResult> {

    @Override
    public SensorReadingAnomalyAccumulator createAccumulator() {
        return new SensorReadingAnomalyAccumulator(new AdaptiveProvenanceAggregateStrategy());
    }

    @Override
    public SensorReadingAnomalyAccumulator add(SensorReading tuple, SensorReadingAnomalyAccumulator accumulator) {
        accumulator.add(tuple);
        return accumulator;
    }

    @Override
    public AnomalyDetectionResult getResult(SensorReadingAnomalyAccumulator accumulator) {
        return accumulator.getAggregatedResult();
    }

    @Override
    public SensorReadingAnomalyAccumulator merge(SensorReadingAnomalyAccumulator a, SensorReadingAnomalyAccumulator b) {
        throw new UnsupportedOperationException("merge");
    }
}
