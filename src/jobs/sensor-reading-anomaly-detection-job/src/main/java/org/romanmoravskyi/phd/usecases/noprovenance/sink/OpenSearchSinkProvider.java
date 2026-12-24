package org.romanmoravskyi.phd.usecases.noprovenance.sink;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.opensearch.sink.Opensearch2Sink;
import org.apache.flink.connector.opensearch.sink.Opensearch2SinkBuilder;
import org.apache.http.HttpHost;
import org.opensearch.action.index.IndexRequest;
import org.romanmoravskyi.phd.usecases.noprovenance.model.AnomalyDetectionResult;

import java.util.HashMap;
import java.util.Map;

public class OpenSearchSinkProvider {

    public static Opensearch2Sink<AnomalyDetectionResult> createAnomalyDetectionResultSink(ParameterTool applicationProperties) {
        return new Opensearch2SinkBuilder<AnomalyDetectionResult>()
                .setBulkFlushMaxActions(applicationProperties.getInt("sink.opensearch.batch.size"))
                .setBulkFlushInterval(applicationProperties.getInt("sink.opensearch.batch.interval.milliseconds"))
                .setHosts(new HttpHost(
                        applicationProperties.get("sink.opensearch.hostname"),
                        applicationProperties.getInt("sink.opensearch.port")))
                .setEmitter((element, context, indexer) -> indexer.add(
                        createAnomalyDetectionResultIndexRequest(element, applicationProperties)))
                .build();
    }

    private static IndexRequest createAnomalyDetectionResultIndexRequest(AnomalyDetectionResult log, ParameterTool applicationProperties) {
        Map<String, Object> jsonMap = new HashMap<>();
        jsonMap.put("sensorId", log.getSensorId());
        jsonMap.put("alertId", log.getAlertId());
        jsonMap.put("minTimestamp", log.getMinTimestamp());
        jsonMap.put("maxTimestamp", log.getMaxTimestamp());
        jsonMap.put("minValue", log.getMin());
        jsonMap.put("maxValue", log.getMax());
        jsonMap.put("averageValue", log.getAverage());
        jsonMap.put("isAnomalyDetected", log.isAnomalyDetected());

        return new IndexRequest(applicationProperties.get("sink.opensearch.aggregated-readings.index")).source(jsonMap);
    }
}
