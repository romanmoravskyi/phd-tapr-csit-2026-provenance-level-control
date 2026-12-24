package org.romanmoravskyi.phd.usecases.backpressureprovenance.job;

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
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.function.SensorReadingAnomalyDetectionAggregateFunction;
import org.romanmoravskyi.phd.usecases.backpressureprovenance.function.BackpressureAnomalyDetectionResultProcessFunction;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.function.SensorReadingRawDataMapFunction;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.job.OutputTags;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.SensorReading;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.sink.OpenSearchSinkProvider;
import org.romanmoravskyi.phd.usecases.backpressureprovenance.source.BackpressureControlSource;

import java.time.Duration;

/**
 * The backpressure controller job. Identical to {@code AdaptiveProvenanceSensorReadingAnomalyDetectionJob} (same data path,
 * same broadcast plane, same sinks, same operator {@code uid}s) except the control source is
 * {@link BackpressureControlSource}. The data-path operators are additionally given explicit {@code name(...)}s
 * (matching their {@code uid}s) so the controller can resolve the monitored vertex by name via the REST API
 * and so the Grafana backpressure/busy/idle panels can filter on a stable {@code task_name}.
 */
public record BackpressureProvenanceSensorReadingAnomalyDetectionJob(String jobName) implements Job {

    public void run(StreamExecutionEnvironment executionEnvironment, ParameterTool parameters) throws Exception {
        KafkaSource<SensorReadingRawData> source = SourceProvider.getSensorReadingRawDataKafkaSource(parameters);
        WatermarkStrategy<SensorReadingRawData> watermarkStrategy = WatermarkStrategy.noWatermarks();

        SingleOutputStreamOperator<SensorReading> sensorStream = executionEnvironment
                .fromSource(source, watermarkStrategy, "kafka-source")
                .uid("kafka-source")
                .map(new SensorReadingRawDataMapFunction())
                .uid("sensor-reading-map-function")
                .name("sensor-reading-map-function");

        DataStream<ProvenanceControlMessage> controlStream = executionEnvironment
                .fromSource(new BackpressureControlSource(parameters), WatermarkStrategy.noWatermarks(), "backpressure-control-source")
                .returns(Types.POJO(ProvenanceControlMessage.class))
                .setParallelism(1)
                .uid("backpressure-control-source")
                .name("backpressure-control-source");

        BroadcastStream<ProvenanceControlMessage> controlBroadcastStream = controlStream
                .broadcast(SensorReadingProvenanceControlFunction.controlStateDescriptor);

        SingleOutputStreamOperator<SensorReading> adaptedSensorStream = sensorStream
                .connect(controlBroadcastStream)
                .process(new SensorReadingProvenanceControlFunction())
                .uid("sensor-reading-provenance-process-function")
                .name("sensor-reading-provenance-process-function");

        SingleOutputStreamOperator<AnomalyDetectionResult> anomalyResultsDataStream = adaptedSensorStream
                .keyBy(SensorReading::getKey)
                .window(TumblingProcessingTimeWindows.of(
                        Duration.ofSeconds(parameters.getInt("processing.windows.size.seconds"))))
                .aggregate(new SensorReadingAnomalyDetectionAggregateFunction())
                .uid("sensor-reading-anomaly-process-window-function")
                .name("sensor-reading-anomaly-process-window-function")
                // This job's own copy of the function; the uid and the name are the same as in the CPU and heap job.
                .process(new BackpressureAnomalyDetectionResultProcessFunction())
                .uid("anomaly-detection-result-process-function")
                .name("anomaly-detection-result-process-function");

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
