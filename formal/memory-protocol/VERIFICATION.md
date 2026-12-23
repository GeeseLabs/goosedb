# R2 verification

A clean local build took 21.17 seconds on one CPU with 2 GB of memory. All 67 theorem audits passed. The repeated audit lines from the build are shown once under the direct compiler command. Ripgrep exit 1 indicates no matches. Both corrupted traces returned the expected failures. The full verification script also checked whitespace-only lines on standard input.

```text
$ lean --version
Lean (version 4.37.1, x86_64-unknown-linux-gnu, commit 6be762c4573d467cf3159beda61a8e74cc269a36, Release)
exit 0 (0.03 s)
$ lake build
✔ [4/21] Built LeanMemoryProtocol.SpillWorkspace (4.4s)
✔ [6/21] Built LeanMemoryProtocol.ClusterProtocol (5.9s)
✔ [8/21] Built LeanMemoryProtocol.SpillWorkspace:c.o (1.4s)
✔ [9/21] Built LeanMemoryProtocol.ClusterProtocol:c.o (941ms)
✔ [10/21] Built LeanMemoryProtocol.TraceVerifier (379ms)
✔ [12/21] Built LeanMemoryProtocol.TraceVerifier:c.o (373ms)
✔ [13/21] Built Main (161ms)
ℹ [14/21] Built LeanMemoryProtocol.AxiomCheck (142ms)
✔ [17/21] Built Main:c.o (58ms)
✔ [18/21] Built «trace-verifier»:exe (4.1s)
✔ [19/21] Built LeanMemoryProtocol (3.2s)
Build completed successfully (21 jobs).
exit 0 (21.17 s)
$ rg -n '\b(sorry|admit|axiom)\b' LeanMemoryProtocol/ Main.lean
exit 1 (0.02 s)
$ lake env lean LeanMemoryProtocol/AxiomCheck.lean
'SpillWorkspace.canonical_order' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.sum_perm' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.empty_spill_valid' depends on axioms: [propext]
'SpillWorkspace.remove_bytes_le' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.grant_valid' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.spill_inv_preserved' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.spill_events_preserve_data_pool' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.fifo_no_bypass' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.run_inv' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.fifo_head_wait_bounded' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.remove_fresh' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.drain' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.fifo_head_eventually_granted_or_rejected' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.fifo_head_eventually_granted' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.exhausted_pool_progress' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.fifo_waiter_progress' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.cancel_all' depends on axioms: [propext, Classical.choice, Quot.sound]
'SpillWorkspace.release_all_zero_bytes' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.priority_lt' does not depend on any axioms
'ClusterProtocol.priority_total' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.priority_trans' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.election_correct' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.winner_unique' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.unique_global_promoted_query' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.downstream_first' does not depend on any axioms
'ClusterProtocol.total_set' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.put_safety' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.donor_held' depends on axioms: [propext]
'ClusterProtocol.donor_live' depends on axioms: [propext]
'ClusterProtocol.transfer_total' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.transfer_safety' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.fund_spec' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.bind_value' does not depend on any axioms
'ClusterProtocol.guard_some' depends on axioms: [propext]
'ClusterProtocol.evict_safety' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.cluster_safety_preserved' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.run_safety' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.local_credit_preserves_central_accounting' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.all_set' depends on axioms: [propext]
'ClusterProtocol.positive_entry' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.pressure_flush_recovers_all_unused_credit' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.frame_put' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.evict_frame' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.step_frame' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.step_good' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.reachable_frame' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.scheduled_replay' depends on axioms: [propext, Classical.choice]
'ClusterProtocol.scheduled_append' depends on axioms: [propext, Classical.choice]
'ClusterProtocol.select_depth' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.excess_member' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.other_holder' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.put_promoted' depends on axioms: [propext, Classical.choice]
'ClusterProtocol.put_rank' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.transfer_rank' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.transfer_decreases' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.fund_decreases' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.prepare_step' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.prepare_promoted' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.consume_prepared' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.promoted_rank_decrease' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.cluster_progress_theorem' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.query_feasibility' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.reachable_completion' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.priority_protects_waiter' depends on axioms: [propext, Classical.choice, Quot.sound]
'ClusterProtocol.local_order_deadlock_witness' depends on axioms: [propext, Classical.choice]
'ClusterProtocol.pipeline_reclamation' depends on axioms: [propext, Classical.choice]
'TraceVerifier.refined_spill_inv' depends on axioms: [propext, Classical.choice, Quot.sound]
exit 0 (0.26 s)
$ lake exe trace-verifier traces/valid.jsonl
OK: 27 steps, zero leak
exit 0 (0.17 s)
$ lake exe trace-verifier traces/cluster.jsonl
OK: 19 steps, zero leak
exit 0 (0.16 s)
$ lake exe trace-verifier traces/surplus.jsonl
OK: 6 steps, zero leak
exit 0 (0.16 s)
$ lake exe trace-verifier traces/invalid-fifo.jsonl
step 6: fifo_no_bypass: ticket 3 bypassed head 2
exit 1 (0.16 s)
$ lake exe trace-verifier traces/invalid-capacity.jsonl
step 10: spill_inv: writerBytes + activeBytes = 101 > totalBytes = 100
exit 1 (0.16 s)
```
