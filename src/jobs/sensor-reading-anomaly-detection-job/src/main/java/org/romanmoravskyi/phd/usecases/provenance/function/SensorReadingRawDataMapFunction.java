package org.romanmoravskyi.phd.usecases.provenance.function;

import org.apache.flink.api.common.functions.MapFunction;
import org.romanmoravskyi.phd.common.model.SensorReadingRawData;
import org.romanmoravskyi.phd.usecases.provenance.model.SensorReading;

public class SensorReadingRawDataMapFunction implements MapFunction<SensorReadingRawData, SensorReading> {

    @Override
    public SensorReading map(SensorReadingRawData value) {
        return new SensorReading(
                value.getSensorId(),
                value.getTimestamp(),
                System.currentTimeMillis(),
                value.getValue());
    }
}
