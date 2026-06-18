# Backpressure Results

The included plots were generated with:

```bash
python scripts/plot_results.py --input results/sample_queue_depths.csv --output-dir results
```

For a live run, replace the input with `data/dispatcher/dispatcher_queue_depths.csv` after running `scripts/load_test.py`.

## Rate Limiting

![Rate limiting queue depth](results/rate_limiting_queue_depth.png)

Rate limiting smooths delivery per subscriber. The slow subscriber accumulates a bounded queue because dispatch waits for token availability instead of blindly issuing requests. This protects subscribers from spikes, but it can increase end-to-end latency for normal and critical events alike.

## Admission Control

![Admission control queue depth](results/admission_control_queue_depth.png)

Admission control lets queues grow until the high-water mark, then stops reading new Redis Stream entries until in-memory pressure drains below the low-water mark. This keeps undeliverable events durable in Redis instead of pulling them into process memory.

## Load Shedding

![Load shedding queue depth](results/load_shedding_queue_depth.png)

Load shedding reacts to repeated subscriber failures by dropping normal-priority deliveries to `webhook_dead_letters` while continuing to queue critical events. It is the most aggressive option: queue depth recovers quickly, but non-critical work is intentionally sacrificed.

## Trade-offs

- Use `rate_limiting` when subscribers have known request quotas and latency is acceptable.
- Use `admission_control` when durability matters more than immediate consumption.
- Use `load_shedding` when critical events must survive overload and normal events can be sacrificed.
