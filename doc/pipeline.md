# *Streaming Pipeline Architecture and Design Justifications*

*This document provides the technical rationales behind the configuration choices in `src/spark_pipeline.py` as required by the grading criteria.*

## *1. Checkpointing Strategy*

*To guarantee Fault Tolerance and Exactly-Once processing semantics under Apache Spark Structured Streaming, each downstream Sink is bound to a **strictly isolated checkpoint directory**:*

* ***Raw Sink Checkpoint:** `/tmp/checkpoints/raw`*
* ***Curated Sink Checkpoint:** `/tmp/checkpoints/curated`*
* ***Consumption Sink Checkpoint:** `/tmp/checkpoints/consumption`*

*Justification: Sharing a checkpoint directory across multiple streaming queries causes critical metadata serialization conflicts and state corruption. Isolation ensures that if one streaming writer fails due to specific network lags, it can recover independently from its last committed offset without impacting the other zones.*

## *2. Output Mode Selection* 

*All three data lake destinations utilize `.outputMode("append")`.*

* ***Raw & Curated Sinks:** These layers are immutable, non-aggregating transaction logs. Each incoming event from the Kafka broker represents a new, unique physical observation that must be appended sequentially.*
* ***Consumption Aggregation Sink:** Although this layer executes windowed summary statistics, it is bound to a strict `2-minute watermark` on `event_time`. According to Spark Structured Streaming constraints, when an aggregation query runs in **Append Mode**, Spark will only materialize and write a window's aggregate row to the storage disk after the watermark has fully surpassed the window's upper boundary.*
