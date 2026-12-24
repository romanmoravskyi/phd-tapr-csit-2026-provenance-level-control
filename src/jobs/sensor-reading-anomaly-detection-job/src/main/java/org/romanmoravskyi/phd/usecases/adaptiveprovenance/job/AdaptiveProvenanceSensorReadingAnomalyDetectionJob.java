package org.romanmoravskyi.phd.usecases.adaptiveprovenance.job;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.romanmoravskyi.phd.Job;
import org.romanmoravskyi.phd.common.helpers.SinkProvider;
import org.romanmoravskyi.phd.common.helpers.SourceProvider;
import org.romanmoravskyi.phd.common.model.SensorReadingRawData;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.function.SensorReadingProvenanceControlFunction;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.function.AnomalyDetectionResultProcessFunction;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.function.SensorReadingAnomalyDetectionAggregateFunction;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.function.SensorReadingRawDataMapFunction;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.SensorReading;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.sink.OpenSearchSinkProvider;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.source.ProvenanceControlSource;

import java.time.Duration;

public record AdaptiveProvenanceSensorReadingAnomalyDetectionJob(String jobName) implements Job {

    public void run(StreamExecutionEnvironment executionEnvironment, ParameterTool parameters) throws Exception {
        KafkaSource<SensorReadingRawData> source = SourceProvider.getSensorReadingRawDataKafkaSource(parameters);
        WatermarkStrategy<SensorReadingRawData> watermarkStrategy = WatermarkStrategy.noWatermarks();

        SingleOutputStreamOperator<SensorReading> sensorStream = executionEnvironment
                .fromSource(source, watermarkStrategy, "kafka-source")
                .uid("kafka-source")
                .map(new SensorReadingRawDataMapFunction())
                .uid("sensor-reading-map-function");

        DataStream<ProvenanceControlMessage> controlStream = executionEnvironment
                .fromSource(new ProvenanceControlSource(parameters), WatermarkStrategy.noWatermarks(), "provenance-control-source")
                .returns(Types.POJO(ProvenanceControlMessage.class))
                .setParallelism(1)
                .uid("provenance-control-source");

        BroadcastStream<ProvenanceControlMessage> controlBroadcastStream = controlStream
                .broadcast(SensorReadingProvenanceControlFunction.controlStateDescriptor);

        SingleOutputStreamOperator<SensorReading> adaptedSensorStream = sensorStream
                .connect(controlBroadcastStream)
                .process(new SensorReadingProvenanceControlFunction())
                .uid("sensor-reading-provenance-process-function");

        SingleOutputStreamOperator<AnomalyDetectionResult> anomalyResultsDataStream = adaptedSensorStream
                .keyBy(SensorReading::getKey)
                .window(TumblingProcessingTimeWindows.of(
                        Duration.ofSeconds(parameters.getInt("processing.windows.size.seconds"))))
                .aggregate(new SensorReadingAnomalyDetectionAggregateFunction())
                .uid("sensor-reading-anomaly-process-window-function")
                .process(new AnomalyDetectionResultProcessFunction())
                .uid("anomaly-detection-result-process-function");

        anomalyResultsDataStream
                .getSideOutput(OutputTags.DETAILED_PROVENANCE)
                .sinkTo(OpenSearchSinkProvider.createAnomalyDetectionProvenanceLogSink(parameters));

        anomalyResultsDataStream
                .getSideOutput(OutputTags.ANOMALY_ALERT)
                .sinkTo(SinkProvider.getAnomalyAlertKafkaSink(parameters));

        anomalyResultsDataStream
                .sinkTo(OpenSearchSinkProvider.createAnomalyDetectionResultSink(parameters));

        executionEnvironment.execute(jobName);
    }
}
