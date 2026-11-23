---
marp: true
theme: rmq
paginate: true
size: 16:9
footer: 'RabbitMQ under variable workloads and failures · single laptop, RabbitMQ 4.4.1 · one run per configuration'
---

<!-- TEMPLATE: `rmqbench render-deck` fills every double-brace placeholder from key_numbers.json and writes deck.md. Edit this file, never deck.md. -->

# Goal and scope

- **Throughput**: how many messages per second, by queue type and message size
- **Latency**: how end-to-end delay grows with offered load
- **Delivery reliability**: what is lost, unknown or duplicated when something fails
- **Recovery**: how long clients notice a failure, and how long until normal again
- *Reproducing results: every experiment is a spec file anyone can re-run — on one laptop*

<!--
Say: We measured four things — throughput, latency, delivery reliability and recovery — for RabbitMQ classic and quorum queues, on one node and a 3-node cluster.
Number: {{all.experiments}} experiments, {{all.runs}} runs, {{all.valid_runs}} valid.
-->

---

<!-- _class: fig -->

# Architecture and message flow

![h:500](assets/architecture.svg)

<!--
Say: Everything runs in one Docker VM: a bench container with our Python harness, and one or three RabbitMQ nodes. Producers publish with confirms, consumers record a message before acknowledging it, and a fault injector kills containers through the Docker socket.
Number: brokers are wiped and restarted before every one of the {{all.runs}} runs.
-->

---

<!-- _class: dense -->

# Method and reproducibility

- Every run: **wipe and restart** brokers, declare topology, 15 s warm-up, measure, drain, write `meta.json`
- Open-loop producers: messages are sent on a schedule, so a slow broker shows up as latency, not as fewer messages
- Every message is logged at send, confirm and receive → loss and duplicates are counted per message
- Spec-driven: `experiments/*.yaml` → `make run EXP=…`; `make reproduce` repeats everything
- Validated against RabbitMQ PerfTest: same rate ({{crosscheck.CC1_classic.harness_consumed_mean}} vs {{crosscheck.CC1_classic.perftest_recv_rate}} msg/s), cross-check passed: {{crosscheck.CC1_classic.pass}} / {{crosscheck.CC2_quorum.pass}}
- One run per configuration ({{all.runs}} runs), configurations in random order

<!--
Say: The harness and RabbitMQ's own load tool agree on throughput, so we trust our numbers.
Number: harness {{crosscheck.CC1_classic.harness_consumed_mean}} vs PerfTest {{crosscheck.CC1_classic.perftest_recv_rate}} msg/s (classic); quorum {{crosscheck.CC2_quorum.harness_consumed_mean}} vs {{crosscheck.CC2_quorum.perftest_recv_rate}}.
-->

---

<!-- _class: fig -->

# Peak throughput (E1)

Classic queues move **{{e1.classic_over_quorum_1KB}}** the messages of quorum queues at 1 KB; a 3-node quorum queue reaches **{{e1.cluster3_over_single_quorum_1KB_pct}}** of one node.

![w:555](../results/pilot/figures/fig_e1_peak_throughput_by_size.png) ![w:555](../results/pilot/figures/fig_e1_cluster_vs_single.png)

<!--
Say: Replication costs throughput: quorum queues write every message to a Raft log, and in a cluster to three of them.
Numbers: 1 KB persistent, single node: classic {{e1.single.classic_persistent_1024B.msg_s}}, quorum {{e1.single.quorum_persistent_1024B.msg_s}} msg/s; cluster quorum {{e1.cluster3.quorum_persistent_1024B.msg_s}} msg/s. At 128 KB classic moves {{e1.single.classic_persistent_128KB.mb_s}} MB/s.
-->

---

<!-- _class: fig -->

# Latency vs load (E2)

On one node, p99 stays below **{{e2.quorum_single.8000.p99_ms}}** up to 8,000 msg/s (no limit found); the 3-node quorum queue holds only **{{e2.quorum_cluster3.peak_sustainable_msg_s}} msg/s**.

![w:555](../results/pilot/figures/fig_e2_latency_vs_load.png) ![w:555](../results/pilot/figures/fig_e2_latency_cdf.png)

<!--
Say: On a single node neither queue type reached its limit within what our Python clients can drive; in the cluster the tail explodes at 2,000 msg/s.
Numbers: cluster p99 {{e2.quorum_cluster3.1000.p99_ms}} at 1,000 and {{e2.quorum_cluster3.2000.p99_ms}} at 2,000 msg/s. Single-node p99 at 8,000: classic {{e2.classic_single.8000.p99_ms}}, quorum {{e2.quorum_single.8000.p99_ms}}. Our client tops out at {{crosscheck.harness_ceiling_ratio}} of PerfTest's rate, so higher loads were not measured with the harness.
-->

---

<!-- _class: fig -->

# Bursts and overload (E3)

A 5× burst is absorbed (window p99 **{{e3.burst.classic.p99_ms}}**, classic); sustained overload builds a backlog and p99 reaches **{{e3.overload.classic.p99_s}}**.

![w:555](../results/pilot/figures/fig_e3_burst_timeseries.png) ![w:555](../results/pilot/figures/fig_e3_overload_timeseries.png)

<!--
Say: Short bursts are fine; when producers outrun consumers for long, latency is simply the time spent waiting in the queue. A full disk makes the broker block publishers instead of losing messages.
Numbers: overload consumers held {{e3.overload.classic.consumed_msg_s}} msg/s; disk alarm stalled publishers for {{e3.disk_alarm.classic.outage_s}} (classic) and {{e3.disk_alarm.quorum.outage_s}} (quorum) with {{e3.disk_alarm.classic.lost}} lost.
-->

---

<!-- _class: fig -->

# Failure: broker crash (E5)

A SIGKILL'd broker is back after **{{e5.classic_persistent_confirms.outage_s}}**; **{{e5.classic_persistent_confirms.lost}}** confirmed messages lost, {{e5.classic_persistent_confirms.unknown}} unknown.

![w:555](../results/pilot/figures/fig_fault_timeline_e5_broker_crash_single_classic-persistent_True-confirms_True.png) ![w:555](../results/pilot/figures/fig_fault_timeline_e5_broker_crash_single_classic-persistent_False-confirms_False.png)

<!--
Say: The broker was down 20 s; clients saw about 22 s including its boot. Even transient messages survived — the consumers kept the queue empty, so nothing was waiting in memory when it died. Durability matters when there is a backlog.
Numbers: outage classic persistent {{e5.classic_persistent_confirms.outage_s}}, quorum {{e5.quorum_persistent_confirms.outage_s}}; without confirms {{e5.classic_transient_noconfirms.lost_unconfirmed_mode}} messages were never delivered and the producer cannot know.
-->

---

<!-- _class: fig -->

# Failure: cluster failover (E6)

Queue's node killed: classic is gone **{{e6.leader_kill.classic.outage_s}}**, quorum fails over. 2 of 3 nodes lost: quorum stops **{{e6.quorum_loss.quorum.outage_s}}**.

![w:555](../results/pilot/figures/fig_fault_timeline_e6_leader_kill_cluster3_classic-kill-home-node.png) ![w:555](../results/pilot/figures/fig_fault_timeline_e6_quorum_loss_cluster3_quorum-quorum-loss.png)

<!--
Say: A classic queue lives on one node; until that node returns, nobody can publish to it. A quorum queue survives losing its leader, but needs a majority — with 2 of 3 nodes down it stops until one comes back.
Numbers: quorum leader kill — no outage at the kill; one stall of {{e6.leader_kill.quorum.outage_s}} started {{e6.leader_kill.quorum.outage_start_s}} after the kill, while the killed node was rejoining (not seen in a repeat run). Quorum loss: {{e6.quorum_loss.quorum.unknown}} unknown, {{e6.quorum_loss.quorum.lost}} lost.
-->

---

<!-- _class: fig -->

# Delivery reliability

**{{all.lost_total}}** confirmed messages lost in {{all.valid_runs}} runs; a crashed consumer's **{{e7.classic.redelivered_rows}}** prefetched messages are redelivered.

![h:410](../results/pilot/figures/fig_reliability_table.png)

<!--
Say: With publisher confirms nothing confirmed was ever lost. "Unknown" means the connection died before the confirm arrived — the producer must decide whether to resend.
Numbers: consumer crash — redelivered {{e7.classic.redelivered_rows}} (= prefetch {{e7.classic.prefetch}}), duplicates {{e7.classic.duplicates}}, lost {{e7.classic.lost}}.
-->

---

<!-- _class: fig -->

# Recovery summary

Outages last about as long as the failure itself, plus the broker's boot; quorum failover is the exception.

![h:400](../results/pilot/figures/fig_recovery_boxplots.png)

<!--
Say: Recovery is dominated by how long the node is away. Throughput is back within a second or two of the clients reconnecting.
Numbers: broker crash recovered at {{e5.classic_persistent_confirms.t_recovered_s}}; classic failover {{e6.leader_kill.classic.t_recovered_s}}; quorum loss {{e6.quorum_loss.quorum.t_recovered_s}}.
-->

---

<!-- _class: dense -->

# Threats to validity

- **One laptop**: 3 brokers and the clients share one fanless MacBook Air and one Docker VM — relative comparisons only
- **Correlated failures**: all "nodes" share one disk and CPU; real servers fail independently
- **Client ceiling**: our Python clients reach {{crosscheck.harness_ceiling_ratio}} of PerfTest's rate — saturation throughput comes from PerfTest (E1)
- **fsync**: Docker Desktop's virtual disk may not honour fsync like a server disk — durability results are optimistic
- **n = 1 per configuration**: no error bars; the quorum leader-kill stall appeared in one of two runs
- Every run is kept and flagged; `make all-experiments` repeats each configuration 3–5×

<!--
Say: Treat the numbers as relative comparisons on one machine, measured once.
Number: {{all.valid_runs}} of {{all.runs}} runs valid; harness ceiling ratio {{crosscheck.harness_ceiling_ratio}}.
-->

---

# Conclusions → live demo

- Classic is **{{e1.classic_over_quorum_1KB}}** faster than quorum on one node; replication costs a cluster **{{e1.cluster3_over_single_quorum_1KB_pct}}** of single-node throughput
- With publisher confirms, **{{all.lost_total}}** confirmed messages were lost in every failure we injected
- A classic queue is unavailable while its node is down (**{{e6.leader_kill.classic.outage_s}}**); quorum queues fail over
- A crashed consumer costs redeliveries (**{{e7.quorum.redelivered_rows}}**), not losses
- **Now: the same failover, live**

<!--
Say: Now the same experiment live: kill the quorum leader while 2,000 messages per second flow.
Number: expect the dashboard to show 0 lost.
-->
