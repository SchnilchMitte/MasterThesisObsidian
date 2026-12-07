
**I’d keep V2 and make the next milestone getting one real switch interface into the twin.** Your benchmark already showed that Kafka could carry control records with a **51.16 ms p99 send-to-consume time** during one run at **4,290 acknowledged synthetic flow records/s**. The more interesting thesis question now is: **When something changes on the network, how long does the twin take to reflect the correct change, and how often does it miss your deadline?**

## 1. Connect Telegraf first, then GoFlow2

I’d bring up the two sources separately so you can verify what each contributes.

|Step|What I’d do|How you know it works|
|---|---|---|
|**1. Inspect one interface through Telegraf**|Pick one switch and one lab interface. Find a gNMI path the device actually supports for interface operational status or an octet counter. Capture a few records and examine the device identifier, interface name, value, units, and timestamp.|You can point to one record and independently confirm its value on the switch.|
|**2. Publish that measurement to Kafka**|Configure Telegraf’s Kafka output for `net.telemetry.interface.v1`. Record the gNMI subscription mode, sampling interval if applicable, and Telegraf’s flush interval. Those timings matter to freshness.|A known change on the lab interface appears in Kafka. You can identify the interface and explain what the timestamp represents.|
|**3. Connect one sFlow exporter to GoFlow2**|Capture a few decoded samples before choosing the Kafka encoding. Inspect the exporter address, input/output interface identifiers, sampling rate, timestamps, and available traffic fields. Then publish to `net.flow.sample.v1`.|During a known traffic transfer, samples arrive from the expected exporter and can be associated with the expected interface.|
|**4. Join the two sources**|Build and verify a small mapping between the interface identifier in GoFlow2 and the interface name in Telegraf. Start with the single interface you already verified.|You can answer, for example, “Which sampled traffic belonged to the interface whose byte counter just increased?”|

Telegraf already provides a gNMI subscription input and Kafka output, and GoFlow2 supports Kafka transport. I’d use those existing integrations before writing any collector code. Keep a real example from each installed collector as a test fixture for your Go consumer. [Telegraf gNMI input](https://docs.influxdata.com/telegraf/v1/input-plugins/gnmi/) · [Telegraf Kafka output](https://docs.influxdata.com/telegraf/v1/output-plugins/kafka/) · [GoFlow2](https://github.com/netsampler/goflow2)

**Why use both?** For your twin, the interface byte counter can answer **“How busy was this interface over the last interval?”** Sampled flow data can help answer **“Which traffic contributed to that activity?”** Keep the sampling rate and aggregation window with any traffic estimate. A particularly useful thesis experiment would be to compare a flow-derived estimate with the interface-counter measurement over the same window.

## 2. Improve the toolkit where your first run exposed gaps

I would prioritize three improvements.

1. **Add a warm-up and save optional per-message measurements.** Your baseline already had a **279 ms** observation. The current summary can’t tell you whether that was the first message on a new connection or a spike halfway through. Warm up before each measured phase, then optionally save the message number, elapsed time since phase start, acknowledgement latency, and consumption latency. That gives you a timeline for investigating outliers.
2. **Report deadline misses directly.** Let the operator specify a target such as `--deadline 100ms` and report `messages received within deadline / messages attempted`. A record arriving in 296 ms counts as successful under the current four-second timeout, but it would be late for a twin with a 100 ms freshness requirement. That distinction matters more to your thesis than another percentile.
3. **Automate repeated experiments and record the client location.** Run several trials per condition, record the achieved traffic rate for each, and include where the probe ran. A Windows-to-NUC1 result and a probe running directly on NUC1 answer different questions. I’d also alternate which condition runs first across trials, with a documented settling interval, because V2 currently always runs baseline first.

I’d do **the first two improvements alongside the collector integration**. They make the existing tool more informative without delaying the first real telemetry result.

## 3. Build one Go service and one experiment tool

**First service — a telemetry-to-twin adapter.** Give it one small job initially: consume `net.telemetry.interface.v1`, identify the device and interface, decode the measurement, and apply it through the twin’s actual update interface. First inspect how the existing NDT accepts data and who owns its state. If the NDT already owns state, the adapter can feed it directly. If that interface is still unavailable, have the adapter emit a timestamped observation and label that milestone **collector-to-adapter latency**. Reserve **twin synchronization latency** for when you can observe the update inside the twin.

For the first implementation, I’d have the adapter answer three operational questions:

- What is the **latest value** for this interface, and when was it observed?
- Has the source **gone stale**, or is the consumer **falling behind Kafka**? These are different failure modes.
- If an older or duplicate update arrives, can it accidentally overwrite newer state?

**Second component — a synchronization experiment runner.** This can be a Go command you launch for an experiment. Give each trial an ID, record a known lab event, observe when the twin reflects it, and calculate elapsed time and deadline misses. Your existing `net.experiment.event.v1` topic is a natural place for trial markers. If the runner observes both endpoints itself, it can use one monotonic clock. If it compares timestamps from the switch, collector, and twin, record their clock synchronization and uncertainty.

I’d add GoFlow2 processing to the adapter **after** the interface-state path works. Its first useful output could be sampled traffic volume per interface over a defined window. I’d defer a separate Health Monitor, State Builder, or Ryu command service until you have a concrete requirement for one. Freshness checks and consumer-lag reporting can initially live in the adapter.

**The first thesis figure I’d aim for** is a plot of **time from a known interface change to the correct state appearing in the twin**, measured repeatedly under three conditions: telemetry alone, telemetry with synthetic Kafka traffic, and telemetry with actual GoFlow2 input. Report the achieved record rate, p50, p99, and percentage of events meeting your chosen deadline. That would connect your existing Kafka benchmark to a measurable claim about the digital twin itself.