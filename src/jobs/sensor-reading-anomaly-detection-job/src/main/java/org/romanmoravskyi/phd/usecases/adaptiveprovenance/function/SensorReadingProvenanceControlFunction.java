package org.romanmoravskyi.phd.usecases.adaptiveprovenance.function;

import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.SensorReading;

public class SensorReadingProvenanceControlFunction extends BroadcastProcessFunction<SensorReading, ProvenanceControlMessage, SensorReading> {

    public static final MapStateDescriptor<String, ProvenanceControlMessage> controlStateDescriptor = new MapStateDescriptor<>(
            "provenanceControlState",
            Types.STRING,
            Types.POJO(ProvenanceControlMessage.class));

    @Override
    public void processElement(SensorReading value, ReadOnlyContext ctx, Collector<SensorReading> out) throws Exception {
        ReadOnlyBroadcastState<String, ProvenanceControlMessage> controlState = ctx.getBroadcastState(controlStateDescriptor);

        ProvenanceControlMessage provenanceControlMessage = controlState.get("control");

        if (provenanceControlMessage == null) {
            provenanceControlMessage = new ProvenanceControlMessage(ProvenanceLevel.DETAILED);
        }

        value.setProvenanceLevel(provenanceControlMessage.getProvenanceMode());
        out.collect(value);
    }

    @Override
    public void processBroadcastElement(
            ProvenanceControlMessage provenanceControlMessage,
            Context ctx,
            Collector<SensorReading> out) throws Exception {

        BroadcastState<String, ProvenanceControlMessage> controlState = ctx.getBroadcastState(controlStateDescriptor);

        controlState.put("control", provenanceControlMessage);
    }
}
