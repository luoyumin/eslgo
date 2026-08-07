# Examples

> ⚠️ **Illustrative only.** These programs demonstrate how to use eslgo's APIs.
> They expect a running FreeSWITCH (default `127.0.0.1:8021` / `ClueCon`) with a
> matching dialplan/endpoints, use placeholder destinations like `user/100`, and
> are **not run or verified by the test suite**. Treat them as starting points,
> not drop-in, tested code. (The library itself is covered by unit, race and
> live-FreeSWITCH integration tests.)

| Example | Shows |
|---|---|
| [`inbound/`](inbound)     | Inbound client: dial, authenticate, originate a call |
| [`outbound/`](outbound)   | Outbound server: handle connections initiated by FreeSWITCH |
| [`events/`](events)       | Subscribe to and print events |
| [`resilient/`](resilient) | Inbound client with TCP keepalive, heartbeat and auto-reconnect |
| [`pool/`](pool)           | Connection pool: concurrent commands to one server |
| [`cluster/`](cluster)     | Multi-server cluster: load-balanced originate, event aggregation, broadcast |
