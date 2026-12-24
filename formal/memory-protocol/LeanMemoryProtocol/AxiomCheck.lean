-- Copyright 2026 GooseDB Developers
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

import LeanMemoryProtocol.TraceVerifier

#print axioms SpillWorkspace.canonical_order
#print axioms SpillWorkspace.sum_perm
#print axioms SpillWorkspace.empty_spill_valid
#print axioms SpillWorkspace.remove_bytes_le
#print axioms SpillWorkspace.grant_valid
#print axioms SpillWorkspace.spill_inv_preserved
#print axioms SpillWorkspace.spill_events_preserve_data_pool
#print axioms SpillWorkspace.fifo_no_bypass
#print axioms SpillWorkspace.run_inv
#print axioms SpillWorkspace.fifo_head_wait_bounded
#print axioms SpillWorkspace.remove_fresh
#print axioms SpillWorkspace.drain
#print axioms SpillWorkspace.fifo_head_eventually_granted_or_rejected
#print axioms SpillWorkspace.fifo_head_eventually_granted
#print axioms SpillWorkspace.exhausted_pool_progress
#print axioms SpillWorkspace.fifo_waiter_progress
#print axioms SpillWorkspace.cancel_all
#print axioms SpillWorkspace.release_all_zero_bytes

#print axioms ClusterProtocol.priority_lt
#print axioms ClusterProtocol.priority_total
#print axioms ClusterProtocol.priority_trans
#print axioms ClusterProtocol.election_correct
#print axioms ClusterProtocol.winner_unique
#print axioms ClusterProtocol.unique_global_promoted_query
#print axioms ClusterProtocol.downstream_first
#print axioms ClusterProtocol.total_set
#print axioms ClusterProtocol.put_safety
#print axioms ClusterProtocol.donor_held
#print axioms ClusterProtocol.donor_live
#print axioms ClusterProtocol.transfer_total
#print axioms ClusterProtocol.transfer_safety
#print axioms ClusterProtocol.fund_spec
#print axioms ClusterProtocol.bind_value
#print axioms ClusterProtocol.guard_some
#print axioms ClusterProtocol.evict_safety
#print axioms ClusterProtocol.cluster_safety_preserved
#print axioms ClusterProtocol.run_safety
#print axioms ClusterProtocol.local_credit_preserves_central_accounting
#print axioms ClusterProtocol.all_set
#print axioms ClusterProtocol.positive_entry
#print axioms ClusterProtocol.pressure_flush_recovers_all_unused_credit
#print axioms ClusterProtocol.frame_put
#print axioms ClusterProtocol.evict_frame
#print axioms ClusterProtocol.step_frame
#print axioms ClusterProtocol.step_good
#print axioms ClusterProtocol.reachable_frame
#print axioms ClusterProtocol.scheduled_replay
#print axioms ClusterProtocol.scheduled_append
#print axioms ClusterProtocol.select_depth
#print axioms ClusterProtocol.excess_member
#print axioms ClusterProtocol.other_holder
#print axioms ClusterProtocol.put_promoted
#print axioms ClusterProtocol.put_rank
#print axioms ClusterProtocol.transfer_rank
#print axioms ClusterProtocol.transfer_decreases
#print axioms ClusterProtocol.fund_decreases
#print axioms ClusterProtocol.prepare_step
#print axioms ClusterProtocol.prepare_promoted
#print axioms ClusterProtocol.consume_prepared
#print axioms ClusterProtocol.promoted_rank_decrease
#print axioms ClusterProtocol.cluster_progress_theorem
#print axioms ClusterProtocol.query_feasibility
#print axioms ClusterProtocol.reachable_completion
#print axioms ClusterProtocol.priority_protects_waiter
#print axioms ClusterProtocol.local_order_deadlock_witness
#print axioms ClusterProtocol.pipeline_reclamation

#print axioms ShuffleProtocol.shuffle_inv_preserved
#print axioms ShuffleProtocol.bounded_pools_never_overflow
#print axioms ShuffleProtocol.dual_watermark_no_oscillation
#print axioms ShuffleProtocol.work_conserving_s3_overflow
#print axioms ShuffleProtocol.roster_reachability_and_hybrid_cut
#print axioms ShuffleProtocol.pending_gc_eventual_zero_leak

#print axioms TraceVerifier.refined_spill_inv
#print axioms TraceVerifier.refined_shuffle_inv
