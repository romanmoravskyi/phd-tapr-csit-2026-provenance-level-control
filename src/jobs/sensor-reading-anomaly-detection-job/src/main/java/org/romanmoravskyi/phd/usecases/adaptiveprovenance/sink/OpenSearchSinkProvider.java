package org.romanmoravskyi.phd.usecases.adaptiveprovenance.sink;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.opensearch.sink.Opensearch2Sink;
import org.apache.flink.connector.opensearch.sink.Opensearch2SinkBuilder;
import org.apache.http.HttpHost;
import org.opensearch.action.index.IndexRequest;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.AnomalyDetectionProvenanceLog;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.SensorReading;

import java.util.*;

public class OpenSearchSinkProvider {

    public static Opensearch2Sink<AnomalyDetectionProvenanceLog> createAnomalyDetectionProvenanceLogSink(ParameterTool applicationProperties) {
        return new Opensearch2SinkBuilder<AnomalyDetectionProvenanceLog>()
                .setBulkFlushMaxActions(applicationProperties.getInt("sink.opensearch.batch.size"))
                .setBulkFlushInterval(applicationProperties.getInt("sink.opensearch.batch.interval.milliseconds"))
                .setHosts(new HttpHost(
                        applicationProperties.get("sink.opensearch.hostname"),
                        applicationProperties.getInt("sink.opensearch.port")))
                .setEmitter((element, context, indexer) -> indexer.add(
                        createAnomalyDetectionProvenanceLogIndexRequest(element, applicationProperties)))
                .build();
    }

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

    private static IndexRequest createAnomalyDetectionProvenanceLogIndexRequest(AnomalyDetectionProvenanceLog log, ParameterTool applicationProperties) {
        Collection<UrdTuple> provenance = log.getDetailedProvenance();

        if (provenance == null) {
            provenance = new ArrayList<>();
        }

        List<Map<String, Object>> provenanceReadings = new ArrayList<>();

        for (UrdTuple tuple : provenance) {
            SensorReading reading = (SensorReading) tuple;
            Map<String, Object> item = new HashMap<>();
            item.put("timestamp", reading.getTimestamp());
            item.put("value", reading.getValue());
            provenanceReadings.add(item);
        }

        Integer tupleCount = null;
        ProvenanceLevel provenanceLevel = log.getProvenanceLevel();

        if (provenanceLevel == ProvenanceLevel.SUMMARY) {
            tupleCount = log.getSummaryProvenance().getTupleCount();
        }
        else if (provenanceLevel == ProvenanceLevel.DETAILED) {
            tupleCount = provenance.size();
        }

        Map<String, Object> jsonMap = new HashMap<>();
        jsonMap.put("sensorId", log.getSensorId());
        jsonMap.put("alertId", log.getAlertId());
        jsonMap.put("timestamp", log.getTimestamp());
        jsonMap.put("provenanceType", provenanceLevel.toString());
        jsonMap.put("detailedProvenance", provenanceReadings);
        jsonMap.put("tupleCount", tupleCount);

        return new IndexRequest(applicationProperties.get("sink.opensearch.anomaly-provenance.index")).source(jsonMap);
    }

    private static IndexRequest createAnomalyDetectionResultIndexRequest(AnomalyDetectionResult log, ParameterTool applicationProperties) {
        Map<String, Object> jsonMap = new HashMap<>();
        jsonMap.put("sensorId", log.getKey());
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
