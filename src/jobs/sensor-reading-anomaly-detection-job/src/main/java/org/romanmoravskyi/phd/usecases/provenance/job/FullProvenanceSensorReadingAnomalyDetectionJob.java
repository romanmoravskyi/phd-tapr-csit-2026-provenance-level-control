package org.romanmoravskyi.phd.usecases.provenance.job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.romanmoravskyi.phd.Job;
import org.romanmoravskyi.phd.common.helpers.SinkProvider;
import org.romanmoravskyi.phd.common.helpers.SourceProvider;
import org.romanmoravskyi.phd.common.model.SensorReadingRawData;
import org.romanmoravskyi.phd.usecases.provenance.function.AnomalyDetectionResultProcessFunction;
import org.romanmoravskyi.phd.usecases.provenance.function.SensorReadingAnomalyDetectionAggregateFunction;
import org.romanmoravskyi.phd.usecases.provenance.function.SensorReadingRawDataMapFunction;
import org.romanmoravskyi.phd.usecases.provenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.usecases.provenance.model.SensorReading;
import org.romanmoravskyi.phd.usecases.provenance.sink.OpenSearchSinkProvider;

import java.time.Duration;

public record FullProvenanceSensorReadingAnomalyDetectionJob(String jobName) implements Job {

    public void run(StreamExecutionEnvironment executionEnvironment, ParameterTool parameters) throws Exception  {
        KafkaSource<SensorReadingRawData> source = SourceProvider.getSensorReadingRawDataKafkaSource(parameters);
        WatermarkStrategy<SensorReadingRawData> watermarkStrategy = WatermarkStrategy.noWatermarks();

        SingleOutputStreamOperator<AnomalyDetectionResult> anomalyResultsDataStream = executionEnvironment
                .fromSource(source, watermarkStrategy, "kafka-source")
                .uid("kafka-source")
                .map(new SensorReadingRawDataMapFunction())
                .uid("sensor-reading-map-function")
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
