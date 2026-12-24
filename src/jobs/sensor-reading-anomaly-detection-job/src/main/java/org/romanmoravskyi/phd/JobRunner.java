package org.romanmoravskyi.phd;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.romanmoravskyi.phd.common.helpers.EnvironmentHelper;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.job.AdaptiveProvenanceSensorReadingAnomalyDetectionJob;
import org.romanmoravskyi.phd.usecases.backpressureprovenance.job.BackpressureProvenanceSensorReadingAnomalyDetectionJob;
import org.romanmoravskyi.phd.usecases.noprovenance.job.NoProvenanceSensorReadingAnomalyDetectionJob;
import org.romanmoravskyi.phd.usecases.provenance.job.FullProvenanceSensorReadingAnomalyDetectionJob;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

public class JobRunner {
    private static final Logger logger = LoggerFactory.getLogger(JobRunner.class);

    private static final DateTimeFormatter RUN_ID_FMT =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment executionEnvironment = StreamExecutionEnvironment.getExecutionEnvironment();
        final ParameterTool parameters = EnvironmentHelper.loadConfig(executionEnvironment, args);

        EnvironmentHelper.configureCheckpointing(executionEnvironment);

        if (executionEnvironment instanceof LocalStreamEnvironment) {
            executionEnvironment.setParallelism(8);
        }

        final String runId = parameters.get("run.id", RUN_ID_FMT.format(Instant.now()));

        final String jobType = parameters.getRequired("job.type");
        final String jobName = String.format("URD-%s-%s", jobType, runId);

        final Job job = getSensorReadingAnomalyDetectionJob(jobType, jobName);

        job.run(executionEnvironment, parameters);
    }

    private static Job getSensorReadingAnomalyDetectionJob(String jobType, String jobName) {
        logger.info("Job type: {}, job name: {}", jobType, jobName);

        return switch (jobType) {
            case "adaptive-provenance" -> new AdaptiveProvenanceSensorReadingAnomalyDetectionJob(jobName);
            case "backpressure-provenance" -> new BackpressureProvenanceSensorReadingAnomalyDetectionJob(jobName);
            case "full-provenance" -> new FullProvenanceSensorReadingAnomalyDetectionJob(jobName);
            case "no-provenance" -> new NoProvenanceSensorReadingAnomalyDetectionJob(jobName);
            default -> throw new IllegalArgumentException("Unknown job type: " + jobType);
        };
    }
}
