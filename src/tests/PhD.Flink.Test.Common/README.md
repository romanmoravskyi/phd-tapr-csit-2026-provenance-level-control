# PhD.Flink.Test.Common

The .NET code the load generator (`src/experiments/shared/load-driver`) builds on: the Avro model of a
raw sensor reading, the Avro serializer and deserializer for Kafka, and the topic names.

## Regenerating the Avro model

Run from the repository root:

```
avrogen -s src/jobs/sensor-reading-anomaly-detection-job/src/main/avro/SensorReadingRawData.avsc src/tests/PhD.Flink.Test.Common --namespace "org.romanmoravskyi.phd.common.model:org.romanmoravskyi.phd.avro.input"
```

The checked-in class was generated with avrogen 1.12.0.
