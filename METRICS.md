# Topic metrics

## Readers and listeners

Pull readers and listeners share six cumulative counters, two gauges, and two histograms. Each series carries the configured `endpoint`, normalized `database` path, optional `consumer`, and `reader.name`. Set the name with `topicoptions.WithReaderName` or `topicoptions.WithListenerReaderName`. An empty or omitted name becomes `default`. Readers with identical labels contribute to the same series.

| Instrument | Kind | Unit | Additional labels | What it measures |
| --- | --- | --- | --- | --- |
| `ydb.topic.reader.received.messages` | Counter | `{message}` | `topic` | Messages accepted from the stream |
| `ydb.topic.reader.delivered.messages` | Counter | `{message}` | `topic` | Messages handed to the application |
| `ydb.topic.reader.received.bytes` | Counter | `By` | | Read response sizes reported by the server, including discarded data |
| `ydb.topic.reader.session.errors` | Counter | `{error}` | `retry_decision`, `status_code`, `error.type` | Session failures for which the SDK decides to retry or stop |
| `ydb.topic.reader.commit.queued` | Counter | `{message}` | `topic` | Offset spans accepted for non-transactional commits |
| `ydb.topic.reader.commit.acknowledged` | Counter | `{message}` | `topic` | Queued offset spans acknowledged by the server |
| `ydb.topic.reader.local_buffer.messages` | Gauge | `{message}` | | Messages buffered for delivery across the reader's topics |
| `ydb.topic.reader.credit_balance_bytes` | Gauge | `By` | | Bytes requested successfully minus bytes received |
| `ydb.topic.reader.message.processing.duration` | Histogram | `s` | `topic`, `codec`, `outcome`, `error_type` | Time to construct one public message from the read response, plus its decompression time |
| `ydb.topic.reader.compression.duration` | Histogram | `s` | `topic`, `codec`, `outcome`, `error_type` | Time spent initializing the decoder and reading decompressed content |

`retry_decision` is `retry` or `stop`. For `transport_error`, `status_code` carries the gRPC code name, such as `Unavailable`. For `ydb_error`, it carries the YDB status name, such as `BAD_SESSION`. Unrecognized gRPC or YDB codes, an unspecified YDB status and an unclassified error have status `unknown`, so the label set stays bounded. An unclassified error also has type `unknown`.

`received.bytes` adds the size the server reports for each decoded read response, before the SDK routes, splits or drops its batches. It is neither the gRPC wire size nor the decompressed payload size. The counters are updated independently, so a snapshot can briefly show more delivered than received messages. Messages the server sends again after a reconnect are counted again.

Each distinct `topic` and `reader.name` value produces its own series. Use a small set of stable logical reader names and read a bounded set of topics.

`commit.queued` adds `end - start` for each accepted range `[start, end)` whose end exceeds the partition session's committed offset. Gaps count toward the span, and duplicate or overlapping submissions count separately. A server acknowledgement adds the full span of each pending range it newly covers to `commit.acknowledged`. Transactional commits can advance the committed offset while ordinary submissions await acknowledgement from the stream.

`local_buffer.messages` decreases when messages leave the buffer through delivery or discard. `credit_balance_bytes` subtracts the server-reported size of each read response and can be negative. Both gauges apply signed deltas. Closing a stream removes its outstanding contribution, including on reconnect.

Go topic messages decode lazily. Reading a compressed message to EOF or to its first decoding error records one sample per histogram. Both histograms exclude the time the message spends buffered, pauses between application reads, and application processing. RAW messages and partial reads that end before EOF or an error produce no samples.

`codec` is `gzip`, `lzop`, `zstd`, or `unknown` for other codec IDs. Successful reads use `outcome=ok`. Failed reads use `outcome=error` and `error_type=decode_error`.

`metrics.WithTraces` reads the topic detail mask once when the option is created. For pull readers, `trace.TopicReaderMessageEvents` enables received and delivered messages, received bytes, both gauges, and both histograms. `trace.TopicReaderStreamEvents` enables the commit counters and session errors. For listeners, `trace.TopicListenerStreamEvents` enables all ten instruments.

## Writers

Set `topicoptions.WithWriterName` to a non-empty, stable name to enable metrics for a logical writer. The SDK preserves the name verbatim. Each series carries `endpoint`, the normalized `database` and `topic` paths, and the writer name. Descriptor-aware counters use `writer.name`. Timers and legacy counters use `writer_name`. Relative topic paths resolve against the database. Writers with identical labels contribute to the same series across reconnects and partition streams.

| Counter | Unit | Additional labels | What it measures |
| --- | --- | --- | --- |
| `ydb.topic.writer.sending.messages` | `{message}` | | Messages admitted to the writer queue |
| `ydb.topic.writer.sending.bytes` | `By` | | Uncompressed payload bytes in admitted messages, excluding metadata and protocol overhead |
| `ydb.topic.writer.written.messages` | `{message}` | | Admitted messages acknowledged by the server, including duplicate and transactional acknowledgement statuses |
| `ydb.topic.writer.session.errors` | `{error}` | `retry_decision`, `status_code`, `error.type` | Stream failures classified by the writer's retry policy, using the same labels as reader session errors |

Admission counts each message once, including when a later send retries or a write times out waiting for an acknowledgement. A multiwriter counts admissions and acknowledgements at the logical writer. Its child streams report their session failures with the parent's labels. A transactional acknowledgement counts when the server accepts the message in the transaction, before the transaction commits.

A retry is counted when backoff completes and the writer proceeds to a replacement attempt.

| Histogram | Unit | Additional labels | What it measures |
| --- | --- | --- | --- |
| `ydb.topic.writer.buffer.wait.duration` | `s` | | Time an admitted write waited for queue capacity |
| `ydb.topic.writer.message.processing.duration` | `s` | `codec`, `outcome`, `error_type` | Time to prepare one message for admission or transport |
| `ydb.topic.writer.compression.duration` | `s` | `codec`, `outcome`, `error_type` | Time spent in one non-RAW compressor invocation, including a failed invocation |
| `ydb.topic.writer.message.ack.duration` | `s` | | Elapsed time from the first transport send of a message's request chunk until the logical writer handles its acknowledgement |

`buffer.wait.duration` records a sample when a write had to wait for queue capacity and the writer subsequently admitted it. Immediate reservations, cancelled waits, and failed admissions contribute zero samples.

Processing starts after the writer reserves queue capacity. With a fixed codec, a classic writer completes processing at queue admission. A multiwriter configured for RAW completes processing when its own queue admits the message. With automatic codec selection, or with a non-RAW codec on a multiwriter, processing ends when the SDK first builds a transport request containing the message. This interval includes queueing and codec selection before request construction. A final synchronous preparation or admission failure records a processing error. A retryable background construction failure leaves the processing interval open for another attempt. Such a message contributes a processing sample only if construction eventually succeeds.

Processing labels RAW messages as `raw`. Both histograms label built-in compression codecs as `gzip`, `lzop`, or `zstd`, and other codec IDs as `unknown`. Successful samples use `outcome=ok` and an empty `error_type`. Failures use `outcome=error` with `preparation_error` for processing or `encode_error` for compression. Compression timing starts after the compressor has been acquired and covers its write and close, including failed writes or closes and codec-selection trials that compress data.

Acknowledgement timing starts at the first transport send of each request chunk, after queue waits, copying, and request construction. It includes retries and reconnects. A multiwriter completes the interval when the parent confirms the acknowledgement. Each acknowledged message with a recorded send time contributes one sample, including a duplicate or transactional acknowledgement.

`trace.TopicWriterStreamEvents` enables the sending and written counters and all four histograms. `trace.TopicWriterStreamLifeCycleEvents` enables the session-error counter. The SDK snapshots both settings when `metrics.WithTraces` creates the option.

## Registry compatibility

Registries can implement `metrics.RegistryWithDescriptors` for counters and `metrics.RegistryWithGaugeDescriptors` for gauges independently. Each capability supplies the corresponding instruments with the names and units above and omits the `consumer` attribute for readers without a consumer. The legacy registration methods build names through `WithSystem` using the registry's separator and receive `reader_name`, `writer_name`, `error_type`, and an empty `consumer` value for a reader without a consumer.

The duration histograms use `TimerVec` and pass Go durations to `Timer.Record`. Registries build timer names with their configured separator. For example, the default OpenTelemetry adapter exports `ydb_topic_writer_message_ack_duration` in seconds. Timers use the fixed labels `reader_name` or `writer_name`. Histograms that track outcomes receive `error_type`, with an empty value on success. Readers without a consumer have an empty `consumer`.

Message, byte, and commit counters use one `Add(int64)` call per positive update, falling back to `Add(float64)` when available. Counters implementing only `Inc()` receive session-error updates, one per decision. The SDK tracks pending commit spans only for topics whose acknowledgement counter supports batched updates. The SDK records metrics synchronously on the reader, listener, and writer paths. Custom registry methods must return promptly without panicking or calling driver, reader, listener, or writer lifecycle methods such as `Close`.

The OpenTelemetry adapter v0.11.1 implements only `Inc()` on counters and uses legacy naming. Support for batched counters and canonical instrument names and units is included in the [OpenTelemetry adapter change](https://github.com/ydb-platform/ydb-go-sdk-otel/pull/37).
