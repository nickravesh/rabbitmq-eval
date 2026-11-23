---
marp: true
theme: rmq
paginate: true
size: 16:9
footer: 'RabbitMQ under variable workloads and failures · single laptop, RabbitMQ 4.4.1 · one run per configuration'
---

<!-- GENERATED from slides/deck.template.md and results/pilot/processed/key_numbers.json (2026-11-23T15:12:56Z); edit the template, then `make slides`. -->

# Goal and scope

- **Throughput**: how many messages per second, by queue type and message size
- **Latency**: how end-to-end delay grows with offered load
- **Delivery reliability**: what is lost, unknown or duplicated when something fails
- **Recovery**: how long clients notice a failure, and how long until normal again
- *Reproducing results: every experiment is a spec file anyone can re-run — on one laptop*

<!--
Say: We measured four things — throughput, latency, delivery reliability and recovery — for RabbitMQ classic and quorum queues, on one node and a 3-node cluster.
Number: 11 experiments, 60 runs, 60 valid.
-->

---

<!-- _class: fig -->

# Architecture and message flow

![h:500](assets/architecture.svg)

<!--
Say: Everything runs in one Docker VM: a bench container with our Python harness, and one or three RabbitMQ nodes. Producers publish with confirms, consumers record a message before acknowledging it, and a fault injector kills containers through the Docker socket.
Number: brokers are wiped and restarted before every one of the 60 runs.
-->

---

<!-- _class: dense -->

# Method and reproducibility

- Every run: **wipe and restart** brokers, declare topology, 15 s warm-up, measure, drain, write `meta.json`
- Open-loop producers: messages are sent on a schedule, so a slow broker shows up as latency, not as fewer messages
- Every message is logged at send, confirm and receive → loss and duplicates are counted per message
- Spec-driven: `experiments/*.yaml` → `make run EXP=…`; `make reproduce` repeats everything
- Validated against RabbitMQ PerfTest: same rate (2,000 vs 2,001 msg/s), cross-check passed: yes / yes
- One run per configuration (60 runs), configurations in random order

<!--
Say: The harness and RabbitMQ's own load tool agree on throughput, so we trust our numbers.
Number: harness 2,000 vs PerfTest 2,001 msg/s (classic); quorum 2,000 vs 2,001.
-->

---

<!-- _class: fig -->

# Peak throughput (E1)

Classic queues move **1.9×** the messages of quorum queues at 1 KB; a 3-node quorum queue reaches **42%** of one node.

![w:555](../results/pilot/figures/fig_e1_peak_throughput_by_size.png) ![w:555](../results/pilot/figures/fig_e1_cluster_vs_single.png)

<!--
Say: Replication costs throughput: quorum queues write every message to a Raft log, and in a cluster to three of them.
Numbers: 1 KB persistent, single node: classic 38,548, quorum 20,559 msg/s; cluster quorum 8,658 msg/s. At 128 KB classic moves 731 MB/s.
-->

---

<!-- _class: fig -->

# Latency vs load (E2)

On one node, p99 stays below **60 ms** up to 8,000 msg/s (no limit found); the 3-node quorum queue holds only **1,000 msg/s**.

![w:555](../results/pilot/figures/fig_e2_latency_vs_load.png) ![w:555](../results/pilot/figures/fig_e2_latency_cdf.png)

<!--
Say: On a single node neither queue type reached its limit within what our Python clients can drive; in the cluster the tail explodes at 2,000 msg/s.
Numbers: cluster p99 18 ms at 1,000 and 1.0 s at 2,000 msg/s. Single-node p99 at 8,000: classic 25 ms, quorum 60 ms. Our client tops out at 0.21 of PerfTest's rate, so higher loads were not measured with the harness.
-->

---

<!-- _class: fig -->

# Bursts and overload (E3)

A 5× burst is absorbed (window p99 **22 ms**, classic); sustained overload builds a backlog and p99 reaches **50.6 s**.

![w:555](../results/pilot/figures/fig_e3_burst_timeseries.png) ![w:555](../results/pilot/figures/fig_e3_overload_timeseries.png)

<!--
Say: Short bursts are fine; when producers outrun consumers for long, latency is simply the time spent waiting in the queue. A full disk makes the broker block publishers instead of losing messages.
Numbers: overload consumers held 982 msg/s; disk alarm stalled publishers for 20.3 s (classic) and 20.0 s (quorum) with 0 lost.
-->

---

<!-- _class: fig -->

# Failure: broker crash (E5)

A SIGKILL'd broker is back after **21.6 s**; **0** confirmed messages lost, 17 unknown.

![w:555](../results/pilot/figures/fig_fault_timeline_e5_broker_crash_single_classic-persistent_True-confirms_True.png) ![w:555](../results/pilot/figures/fig_fault_timeline_e5_broker_crash_single_classic-persistent_False-confirms_False.png)

<!--
Say: The broker was down 20 s; clients saw about 22 s including its boot. Even transient messages survived — the consumers kept the queue empty, so nothing was waiting in memory when it died. Durability matters when there is a backlog.
Numbers: outage classic persistent 21.6 s, quorum 21.8 s; without confirms 4 messages were never delivered and the producer cannot know.
-->

---

<!-- _class: fig -->

# Failure: cluster failover (E6)

Queue's node killed: classic is gone **32.3 s**, quorum fails over. 2 of 3 nodes lost: quorum stops **32.3 s**.

![w:555](../results/pilot/figures/fig_fault_timeline_e6_leader_kill_cluster3_classic-kill-home-node.png) ![w:555](../results/pilot/figures/fig_fault_timeline_e6_quorum_loss_cluster3_quorum-quorum-loss.png)

<!--
Say: A classic queue lives on one node; until that node returns, nobody can publish to it. A quorum queue survives losing its leader, but needs a majority — with 2 of 3 nodes down it stops until one comes back.
Numbers: quorum leader kill — no outage at the kill; one stall of 4.7 s started 56.4 s after the kill, while the killed node was rejoining (not seen in a repeat run). Quorum loss: 22,006 unknown, 0 lost.
-->

---

<!-- _class: fig -->

# Delivery reliability

**0** confirmed messages lost in 60 runs; a crashed consumer's **100** prefetched messages are redelivered.

![h:410](../results/pilot/figures/fig_reliability_table.png)

<!--
Say: With publisher confirms nothing confirmed was ever lost. "Unknown" means the connection died before the confirm arrived — the producer must decide whether to resend.
Numbers: consumer crash — redelivered 100 (= prefetch 100), duplicates 0, lost 0.
-->

---

<!-- _class: fig -->

# Recovery summary

Outages last about as long as the failure itself, plus the broker's boot; quorum failover is the exception.

![h:400](../results/pilot/figures/fig_recovery_boxplots.png)

<!--
Say: Recovery is dominated by how long the node is away. Throughput is back within a second or two of the clients reconnecting.
Numbers: broker crash recovered at 22.0 s; classic failover 33.0 s; quorum loss 32.0 s.
-->

---

<!-- _class: dense -->

# Threats to validity

- **One laptop**: 3 brokers and the clients share one fanless MacBook Air and one Docker VM — relative comparisons only
- **Correlated failures**: all "nodes" share one disk and CPU; real servers fail independently
- **Client ceiling**: our Python clients reach 0.21 of PerfTest's rate — saturation throughput comes from PerfTest (E1)
- **fsync**: Docker Desktop's virtual disk may not honour fsync like a server disk — durability results are optimistic
- **n = 1 per configuration**: no error bars; the quorum leader-kill stall appeared in one of two runs
- Every run is kept and flagged; `make all-experiments` repeats each configuration 3–5×

<!--
Say: Treat the numbers as relative comparisons on one machine, measured once.
Number: 60 of 60 runs valid; harness ceiling ratio 0.21.
-->

---

# Conclusions → live demo

- Classic is **1.9×** faster than quorum on one node; replication costs a cluster **42%** of single-node throughput
- With publisher confirms, **0** confirmed messages were lost in every failure we injected
- A classic queue is unavailable while its node is down (**32.3 s**); quorum queues fail over
- A crashed consumer costs redeliveries (**100**), not losses
- **Now: the same failover, live**

<!--
Say: Now the same experiment live: kill the quorum leader while 2,000 messages per second flow.
Number: expect the dashboard to show 0 lost.
-->
