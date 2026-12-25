#include "fabric_internal.hpp"

#include "apf/codec.hpp"
#include "apf/process.hpp"

#include <algorithm>
#include <limits>
#include <set>
#include <utility>

namespace apf {

// Defined below with the capability publication logic; declared here because
// accelerator registration publishes capability atomically with identity.
Result<CapabilityGeneration> publish_capability_locked(FabricState& state,
                                                       const AcceleratorId& accelerator_id,
                                                       PartitionCapability capability,
                                                       std::uint64_t now_ms,
                                                       bool force_new_generation);

// ---------------------------------------------------------------------------
// State helpers
// ---------------------------------------------------------------------------

void record_event(FabricState& state, ExplanationCode code, std::string subject,
                  std::string detail) {
  FabricEvent event;
  event.code = code;
  event.subject = std::move(subject);
  event.detail = std::move(detail);
  event.at_ms = state.clock ? state.clock->now_ms() : system_now_ms();
  event.sequence = ++state.event_sequence;
  state.events.push_back(std::move(event));
  while (state.events.size() > state.limits.max_events) {
    state.events.pop_front();
  }
}

void bump_state_generation(FabricState& state) {
  const Result<StateGeneration> next = state.state_generation.next();
  if (next.ok()) {
    state.state_generation = next.value();
  }
}

/// True for states that deliberately preserve whichever bucket already holds
/// the partition's capacity. This is what makes restart and ambiguity handling
/// conservative: capacity is not handed back until the runtime can prove the
/// partition is gone.
bool state_keeps_current_bucket(PartitionState state) {
  switch (state) {
    case PartitionState::RevalidationRequired:
    case PartitionState::Offline:
    case PartitionState::Destroying:
      return true;
    default:
      return false;
  }
}

std::optional<CapacityBucket> bucket_for_state(PartitionState state) {
  switch (state) {
    case PartitionState::Reserved:
    case PartitionState::Creating:
      return CapacityBucket::Reserved;
    case PartitionState::Active:
    case PartitionState::Degraded:
      return CapacityBucket::Active;
    case PartitionState::Draining:
      return CapacityBucket::Draining;
    case PartitionState::ReconfigurationRequired:
      return CapacityBucket::ReconfigurationHeld;
    default:
      return std::nullopt;
  }
}

Status apply_capacity_transition(CapacityLedger& ledger, PartitionRecord& record,
                                 PartitionState target_state) {
  if (state_keeps_current_bucket(target_state)) {
    return success();
  }
  const std::optional<CapacityBucket> target = bucket_for_state(target_state);
  if (target == record.held_bucket) {
    return success();
  }
  if (target.has_value() && !record.held_bucket.has_value()) {
    // A record whose capacity the ledger does not currently attribute — an
    // observed partition recorded during reconciliation — takes its capacity
    // from free when it becomes authoritative again. If free capacity is not
    // available the transition fails instead of inventing capacity.
    const Status status = ledger.move_between(CapacityBucket::Free, *target, record.resources);
    if (!status.ok()) {
      return failure(ErrorCode::InsufficientCapacity,
                     "capacity cannot be accounted for this partition", record.id.str());
    }
    record.held_bucket = target;
    return success();
  }
  if (!target.has_value()) {
    if (!record.held_bucket.has_value()) {
      return success();
    }
    const Status status =
        ledger.move_between(*record.held_bucket, CapacityBucket::Free, record.resources);
    if (!status.ok()) {
      return status;
    }
    record.held_bucket.reset();
    return success();
  }
  const Status status = ledger.move_between(*record.held_bucket, *target, record.resources);
  if (!status.ok()) {
    return status;
  }
  record.held_bucket = target;
  return success();
}

Status transition_partition(FabricState& state, PartitionRecord& record, PartitionState to,
                            std::string reason) {
  const PartitionState from = record.state;
  const Status allowed = validate_transition(from, to);
  if (!allowed.ok()) {
    return failure(allowed.error().code, allowed.error().message,
                   std::string(to_string(from)) + " -> " + to_string(to) + " (" +
                       record.id.str() + ")");
  }
  if (from == to) {
    return success();
  }
  CapacityLedger* ledger = state.find_ledger(record.accelerator);
  if (ledger == nullptr) {
    return failure(ErrorCode::CorruptState, "partition has no capacity ledger", record.id.str());
  }
  // The record and its ledger change together or not at all: a refused
  // transition must leave neither of them behind in the new state.
  PartitionRecord updated = record;
  CapacityLedger working = *ledger;
  const Status capacity = apply_capacity_transition(working, updated, to);
  if (!capacity.ok()) {
    return capacity;
  }
  const std::uint64_t now = state.clock ? state.clock->now_ms() : system_now_ms();
  updated.state = to;
  updated.last_transition_at_ms = now;
  updated.last_transition_reason = std::move(reason);
  if (to != PartitionState::Draining && to != PartitionState::Destroying &&
      to != PartitionState::ReconfigurationRequired) {
    // The drain gate belongs to the drained state. Progress kept beyond it
    // would describe a drain that no longer exists, which no later load accepts.
    updated.drain = DrainProgress{};
  }
  const Status validation = updated.validate();
  if (!validation.ok()) {
    return validation;
  }
  const Status accounting = working.validate();
  if (!accounting.ok()) {
    return failure(ErrorCode::CorruptState, "accounting does not close after a transition",
                   record.id.str() + ": " + to_string(accounting.error()));
  }
  record = std::move(updated);
  *ledger = working;
  return success();
}

bool occupies_device(PartitionState state) noexcept {
  return !is_terminal_state(state) && state != PartitionState::Unpartitioned;
}

std::uint64_t evidence_window_ms(std::uint64_t policy_ms, std::uint64_t requested_ms) noexcept {
  if (policy_ms == 0) {
    return requested_ms;
  }
  return requested_ms == 0 ? policy_ms : std::min(policy_ms, requested_ms);
}

bool evidence_current(const EvidenceStamp& evidence, std::uint64_t now_ms,
                      std::uint64_t window_ms) noexcept {
  if (!evidence.is_fresh_at(now_ms)) {
    return false;
  }
  return window_ms == 0 || now_ms <= evidence.observed_at_ms ||
         now_ms - evidence.observed_at_ms <= window_ms;
}

namespace {

/// Everything a binding names except the layout.
Status validate_binding_authority(const FabricState& state, const PlanBinding& binding,
                                  std::uint64_t now_ms, bool require_fresh_evidence) {
  if (binding.expired_at(now_ms)) {
    return failure(ErrorCode::StalePlan, "plan validity window has expired",
                   std::to_string(binding.valid_until_ms));
  }
  if (!binding.accelerator.valid()) {
    return failure(ErrorCode::StalePlan, "plan does not bind an accelerator");
  }
  if (binding.coordinator_epoch != state.coordinator_epoch) {
    return failure(ErrorCode::StaleCoordinatorEpoch,
                   "coordinator epoch advanced after the plan was built");
  }
  const AcceleratorRecord* accelerator = state.find_accelerator(binding.accelerator);
  if (accelerator == nullptr) {
    return failure(ErrorCode::StalePlan, "planned accelerator is no longer registered");
  }
  if (accelerator->generation != binding.accelerator_generation) {
    return failure(ErrorCode::StaleGeneration, "device generation changed after the plan was built");
  }
  if (accelerator->boot_id != binding.accelerator_boot) {
    return failure(ErrorCode::StaleGeneration,
                   "device incarnation changed after the plan was built");
  }
  if (accelerator->capability.generation != binding.capability_generation) {
    return failure(ErrorCode::CapabilityChanged,
                   "capability generation changed after the plan was built");
  }
  if (accelerator->topology_generation != binding.topology_generation) {
    return failure(ErrorCode::StaleGeneration,
                   "topology generation changed after the plan was built");
  }
  if (!accelerator->evidence.is_observed()) {
    return failure(ErrorCode::StaleEvidence, "device has no current physical evidence");
  }
  if (require_fresh_evidence &&
      !evidence_current(accelerator->evidence, now_ms, state.policy.max_evidence_age_ms)) {
    return failure(ErrorCode::StaleEvidence, "device evidence is no longer fresh");
  }
  return success();
}

bool binding_names(const PlanBinding& binding, const PartitionRecord& record) {
  return std::any_of(binding.layout.begin(), binding.layout.end(), [&record](const auto& bound) {
    return bound.first == record.id && bound.second == record.generation;
  });
}

/// Layout binding: any partition on the device that appeared, disappeared, or
/// changed generation invalidates the plan.
Status validate_binding_layout(const FabricState& state, const PlanBinding& binding) {
  std::size_t seen = 0;
  for (const auto& entry : state.partitions) {
    const PartitionRecord& record = entry.second;
    if (record.accelerator != binding.accelerator || !occupies_device(record.state)) {
      continue;
    }
    if (!binding_names(binding, record)) {
      return failure(ErrorCode::StalePlan,
                     "device layout contains a partition the plan did not bind",
                     record.id.str() + " generation=" +
                         std::to_string(record.generation.value()));
    }
    ++seen;
  }
  if (seen != binding.layout.size()) {
    return failure(ErrorCode::StalePlan,
                   "a partition the plan bound is no longer present on the device",
                   std::to_string(binding.layout.size() - seen) + " missing");
  }
  return success();
}

}  // namespace

Status validate_plan_binding(const FabricState& state, const PartitionPlan& plan,
                             std::uint64_t now_ms, bool require_fresh_evidence) {
  if (plan.binding.policy_generation != state.policy_generation) {
    return failure(ErrorCode::PolicyChanged, "policy generation changed after the plan was built");
  }
  if (plan.terminal) {
    return failure(ErrorCode::StalePlan, "plan has already been discarded or consumed");
  }
  const Status authority =
      validate_binding_authority(state, plan.binding, now_ms, require_fresh_evidence);
  if (!authority.ok()) {
    return authority;
  }
  return validate_binding_layout(state, plan.binding);
}

std::shared_ptr<const FabricSnapshot> build_snapshot(const FabricState& state,
                                                     std::uint64_t now_ms) {
  auto snapshot = std::make_shared<FabricSnapshot>();
  snapshot->generation = state.snapshot_generation;
  snapshot->state_generation = state.state_generation;
  snapshot->coordinator_epoch = state.coordinator_epoch;
  snapshot->created_at_ms = now_ms;
  snapshot->closed = state.closed;
  snapshot->instance_id = state.instance_id;
  snapshot->policy = state.policy;
  for (const auto& entry : state.accelerators) {
    AcceleratorView view;
    view.accelerator = entry.second;
    const auto ledger = state.ledgers.find(entry.first);
    if (ledger != state.ledgers.end()) {
      view.ledger = ledger->second;
    }
    view.freshness = view.accelerator.evidence.freshness_at(now_ms);
    for (const auto& partition_entry : state.partitions) {
      const PartitionRecord& record = partition_entry.second;
      if (record.accelerator != entry.second.id) {
        continue;
      }
      view.partitions.push_back(record.id);
      if (record.state == PartitionState::Active) {
        ++view.active_partitions;
      } else if (record.state == PartitionState::Draining) {
        ++view.draining_partitions;
      }
      if (record.evidence.freshness_at(now_ms) != EvidenceFreshness::Fresh) {
        ++view.stale_partitions;
      }
    }
    snapshot->accelerators.push_back(std::move(view));
  }
  for (const auto& entry : state.profiles) {
    snapshot->profiles.push_back(entry.second);
  }
  for (const auto& entry : state.partitions) {
    snapshot->partitions.push_back(entry.second);
  }
  for (const auto& entry : state.reservations) {
    snapshot->reservations.push_back(entry.second);
  }
  for (const auto& entry : state.attempts) {
    snapshot->attempts.push_back(entry.second);
  }
  for (const auto& entry : state.assignments) {
    snapshot->assignments.push_back(entry.second);
  }
  for (const auto& entry : state.workers) {
    snapshot->workers.push_back(entry.second);
  }
  return snapshot;
}

std::uint64_t snapshot_digest(const FabricSnapshot& snapshot) noexcept {
  const std::string rendered = snapshot.render_logical();
  std::uint64_t hash = 1469598103934665603ull;
  for (const char ch : rendered) {
    hash ^= static_cast<std::uint8_t>(ch);
    hash *= 1099511628211ull;
  }
  return hash;
}

namespace {

Status check_open(const FabricState& state) {
  if (state.closed) {
    return failure(ErrorCode::Closed, "runtime instance is closed");
  }
  return success();
}

void ensure_evidence(EvidenceStamp& stamp, EvidenceProvenance provenance, const std::string& source,
                     std::uint64_t ttl_ms, std::uint64_t now_ms, EvidenceGeneration generation) {
  if (stamp.is_observed()) {
    if (stamp.ttl_ms == 0) {
      stamp.ttl_ms = ttl_ms;
    }
    return;
  }
  stamp.observed = true;
  stamp.generation = generation;
  stamp.observed_at_ms = now_ms;
  stamp.ttl_ms = ttl_ms;
  stamp.source = source;
  if (stamp.provenance == EvidenceProvenance::Unknown) {
    stamp.provenance = provenance;
  }
}

// Reservation settlement is defined with the mutation plumbing below; device
// registration needs it to fence what a new device state invalidates.
Status fence_reservation_locked(FabricState& state, PartitionReservation& reservation,
                                std::string reason, std::uint64_t now_ms);
void lose_attempt_locked(FabricState& state, PartitionAttempt& attempt, std::string detail,
                         std::uint64_t now_ms);
void expire_reservations_locked(FabricState& state, std::uint64_t now_ms);

bool attempt_in_flight(const PartitionAttempt& attempt) {
  return attempt.state == AttemptState::Registered || attempt.state == AttemptState::Dispatched;
}

/// True while the reservation's own attempt may still have changed the device.
bool reservation_attempt_unsettled(const FabricState& state,
                                   const PartitionReservation& reservation) {
  if (!reservation.attempt.valid()) {
    return false;
  }
  const PartitionAttempt* attempt = state.find_attempt(reservation.attempt);
  return attempt != nullptr && !attempt_settled(attempt->state);
}

bool device_has_attempt_in_flight(const FabricState& state, const AcceleratorId& accelerator) {
  return std::any_of(state.attempts.begin(), state.attempts.end(), [&](const auto& entry) {
    return entry.second.accelerator == accelerator && attempt_in_flight(entry.second);
  });
}

/// Records that the physical layout of a device may have changed, so that an
/// observation taken earlier is not applied over the newer state.
void note_layout_change(FabricState& state, const AcceleratorId& accelerator) {
  ++state.layout_sequence[accelerator.value()];
}

/// Drops every plan that can never be used again. A plan behind a reservation
/// that is still open stays, because execution revalidates it.
void prune_plans(FabricState& state, std::uint64_t now_ms) {
  std::set<std::uint64_t> referenced;
  for (const auto& entry : state.reservations) {
    if (!reservation_is_terminal(entry.second.lifecycle) ||
        reservation_attempt_unsettled(state, entry.second)) {
      referenced.insert(entry.second.plan.value());
    }
  }
  for (auto it = state.plans.begin(); it != state.plans.end();) {
    const PartitionPlan& plan = it->second;
    const bool spent = plan.terminal || !plan.feasible() ||
                       !validate_plan_binding(state, plan, now_ms, false).ok();
    if (spent && referenced.count(it->first) == 0) {
      it = state.plans.erase(it);
    } else {
      ++it;
    }
  }
}

Status make_room_for_plan(FabricState& state, std::uint64_t now_ms) {
  if (state.plans.size() < state.limits.max_pending_plans) {
    return success();
  }
  prune_plans(state, now_ms);
  if (state.plans.size() >= state.limits.max_pending_plans) {
    return failure(ErrorCode::LimitExceeded, "pending plan registry is full");
  }
  return success();
}

/// Drops the oldest settled attempts until one more fits.
void prune_attempts(FabricState& state) {
  for (auto it = state.attempts.begin();
       it != state.attempts.end() && state.attempts.size() >= state.limits.max_attempt_history;) {
    if (attempt_settled(it->second.state)) {
      it = state.attempts.erase(it);
    } else {
      ++it;
    }
  }
}

Status make_room_for_reservation(FabricState& state) {
  std::size_t active_reservations = 0;
  for (const auto& entry : state.reservations) {
    if (entry.second.holds_capacity()) {
      ++active_reservations;
    }
  }
  if (active_reservations >= state.limits.max_active_reservations) {
    return failure(ErrorCode::LimitExceeded, "too many reservations hold capacity");
  }
  for (auto it = state.reservations.begin();
       it != state.reservations.end() &&
       state.reservations.size() >= state.limits.max_reservations;) {
    if (reservation_is_terminal(it->second.lifecycle) &&
        !reservation_attempt_unsettled(state, it->second)) {
      it = state.reservations.erase(it);
    } else {
      ++it;
    }
  }
  if (state.reservations.size() >= state.limits.max_reservations) {
    return failure(ErrorCode::LimitExceeded, "reservation registry is full");
  }
  return success();
}

/// Makes room for count more partition records by dropping the oldest ones that
/// no longer stand for a physical partition.
Status make_room_for_partitions(FabricState& state, std::size_t count) {
  if (count <= state.limits.max_partitions &&
      state.partitions.size() <= state.limits.max_partitions - count) {
    return success();
  }
  std::set<std::uint64_t> referenced;
  for (const auto& entry : state.reservations) {
    if (!reservation_is_terminal(entry.second.lifecycle)) {
      for (const PartitionId partition : entry.second.partitions) {
        referenced.insert(partition.value());
      }
    }
  }
  for (const auto& entry : state.attempts) {
    if (!attempt_settled(entry.second.state)) {
      for (const PartitionId partition : entry.second.partitions) {
        referenced.insert(partition.value());
      }
    }
  }
  for (auto it = state.partitions.begin();
       it != state.partitions.end() && state.partitions.size() + count > state.limits.max_partitions;) {
    if (!occupies_device(it->second.state) && referenced.count(it->first) == 0) {
      it = state.partitions.erase(it);
    } else {
      ++it;
    }
  }
  if (state.partitions.size() + count > state.limits.max_partitions) {
    return failure(ErrorCode::LimitExceeded, "partition registry is full");
  }
  return success();
}

Status check_accelerator_partition_bound(const FabricState& state,
                                         const AcceleratorId& accelerator, std::size_t count) {
  std::size_t resident = 0;
  for (const auto& entry : state.partitions) {
    if (entry.second.accelerator == accelerator && occupies_device(entry.second.state)) {
      ++resident;
    }
  }
  const std::size_t bound = state.limits.max_partitions_per_accelerator;
  if (count > bound || resident > bound - count) {
    return failure(ErrorCode::LimitExceeded, "accelerator partition bound is reached",
                   std::to_string(resident) + " + " + std::to_string(count) + " > " +
                       std::to_string(bound));
  }
  return success();
}

/// Ledger for new physical totals that still attributes everything partitions
/// and open reservations hold on the device. Capacity that no longer fits is
/// refused, or reported in unattributed when the caller can revalidate it.
Status rebuild_ledger(const FabricState& state, const AcceleratorId& accelerator,
                      const ResourceVector& totals, CapacityLedger& out,
                      std::vector<PartitionId>* unattributed) {
  Status status = out.initialize_totals(totals);
  if (!status.ok()) {
    return status;
  }
  const CapacityLedger* previous = state.find_ledger(accelerator);
  if (previous == nullptr) {
    return success();
  }
  (void)out.mark_unavailable(previous->bucket(CapacityBucket::Unavailable));
  for (const auto& entry : state.partitions) {
    const PartitionRecord& record = entry.second;
    if (record.accelerator != accelerator || !record.held_bucket.has_value()) {
      continue;
    }
    status = out.move_between(CapacityBucket::Free, *record.held_bucket, record.resources);
    if (!status.ok()) {
      if (unattributed == nullptr) {
        return failure(ErrorCode::InsufficientCapacity,
                       "published physical capacity is smaller than what partitions hold",
                       record.id.str() + ": " + to_string(status.error()));
      }
      unattributed->push_back(record.id);
    }
  }
  for (const auto& entry : state.reservations) {
    const PartitionReservation& reservation = entry.second;
    if (reservation.accelerator != accelerator || !reservation.destructive ||
        reservation.resources.empty()) {
      continue;
    }
    status = out.reserve(reservation.resources);
    if (!status.ok() && unattributed == nullptr) {
      return failure(ErrorCode::InsufficientCapacity,
                     "published physical capacity is smaller than what a reservation holds",
                     reservation.id.str());
    }
  }
  return success();
}

/// A new device incarnation invalidates everything that was bound to the old
/// one: attempts in flight are unknown, reservations are fenced and partitions
/// have to be revalidated.
void device_reset_locked(FabricState& state, const AcceleratorId& accelerator,
                         const std::string& reason, std::uint64_t now_ms) {
  for (auto& entry : state.attempts) {
    if (entry.second.accelerator == accelerator && attempt_in_flight(entry.second)) {
      lose_attempt_locked(state, entry.second, reason, now_ms);
    }
  }
  for (auto& entry : state.reservations) {
    if (entry.second.accelerator == accelerator &&
        !reservation_is_terminal(entry.second.lifecycle)) {
      (void)fence_reservation_locked(state, entry.second, reason, now_ms);
    }
  }
  for (auto& entry : state.partitions) {
    PartitionRecord& partition = entry.second;
    if (partition.accelerator != accelerator || !occupies_device(partition.state)) {
      continue;
    }
    const Status moved =
        transition_partition(state, partition, PartitionState::RevalidationRequired, reason);
    if (!moved.ok()) {
      record_event(state, ExplanationCode::ReconciledDeviceReset, partition.id.str(),
                   to_string(moved.error()));
    }
  }
  note_layout_change(state, accelerator);
}

bool is_worker_bound(const PartitionReservation& reservation, const WorkerId& worker,
                     const WorkerBootId& boot) {
  return reservation.worker == worker && reservation.worker_boot == boot;
}

/// True when the identity is the current, unfenced incarnation of its worker.
bool worker_is_current(const FabricState& state, const WorkerId& worker,
                       const WorkerBootId& boot) {
  const auto it = state.workers.find(worker.value());
  return it != state.workers.end() && it->second.boot == boot && !it->second.fenced;
}

}  // namespace

struct PartitionFabric::Impl {
  mutable std::mutex mutex;
  FabricState state;
  std::shared_ptr<AcceleratorBackend> local_backend;
  std::vector<std::shared_ptr<const FabricSnapshot>> snapshots;
  std::size_t snapshot_retention{8};
  bool require_worker_for_mutation{false};
  /// Held across a whole save, never together with the state lock being taken
  /// by the same thread first.
  std::mutex save_mutex;

  std::uint64_t now() const {
    return state.clock ? state.clock->now_ms() : system_now_ms();
  }

  /// Installs an imported state. The limits, the clock and the instance name
  /// are read without the lock and stay what they are.
  void replace_state(FabricState&& next) {
    state.coordinator_epoch = next.coordinator_epoch;
    state.state_generation = next.state_generation;
    state.policy_generation = next.policy_generation;
    state.policy = std::move(next.policy);
    state.ids = next.ids;
    state.accelerators = std::move(next.accelerators);
    state.ledgers = std::move(next.ledgers);
    state.stable_keys = std::move(next.stable_keys);
    state.key_index = std::move(next.key_index);
    state.profiles = std::move(next.profiles);
    state.partitions = std::move(next.partitions);
    state.plans = std::move(next.plans);
    state.reservations = std::move(next.reservations);
    state.attempts = std::move(next.attempts);
    state.assignments = std::move(next.assignments);
    state.workers = std::move(next.workers);
    state.accelerator_owner = std::move(next.accelerator_owner);
    state.fenced_boots = std::move(next.fenced_boots);
    state.layout_sequence = std::move(next.layout_sequence);
    state.evidence_generation = next.evidence_generation;
    state.events = std::move(next.events);
    state.event_sequence = next.event_sequence;
  }
};

// ---------------------------------------------------------------------------
// Construction and lifecycle
// ---------------------------------------------------------------------------

PartitionFabric::PartitionFabric(FabricOptions options) : impl_(std::make_unique<Impl>()) {
  impl_->state.limits = options.limits;
  impl_->state.clock = options.clock ? options.clock : make_system_clock();
  impl_->state.policy = make_default_policy(PolicyGeneration::first());
  impl_->state.policy_generation = PolicyGeneration::first();
  impl_->state.coordinator_epoch =
      options.coordinator_epoch.known() ? options.coordinator_epoch : CoordinatorEpoch::first();
  impl_->state.instance_id = options.instance_id.empty() ? "apf-instance" : options.instance_id;
  impl_->state.opened_at_ms = impl_->now();
  impl_->local_backend = options.local_backend;
  impl_->require_worker_for_mutation = options.require_worker_for_mutation;
  impl_->snapshot_retention =
      options.snapshot_retention == 0 ? 1
                                      : std::min(options.snapshot_retention,
                                                 options.limits.max_snapshot_retention);
}

PartitionFabric::~PartitionFabric() = default;

const Limits& PartitionFabric::limits() const noexcept { return impl_->state.limits; }

const std::string& PartitionFabric::instance_id() const noexcept { return impl_->state.instance_id; }

CoordinatorEpoch PartitionFabric::coordinator_epoch() const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  return impl_->state.coordinator_epoch;
}

StateGeneration PartitionFabric::state_generation() const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  return impl_->state.state_generation;
}

bool PartitionFabric::closed() const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  return impl_->state.closed;
}

Status PartitionFabric::close() {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  if (state.closed) {
    return success();
  }
  const std::uint64_t now = impl_->now();
  // Pending physical attempts are classified, never asserted as cancelled: the
  // partitions they may have produced keep their capacity until reconciliation.
  for (auto& entry : state.attempts) {
    if (attempt_in_flight(entry.second)) {
      lose_attempt_locked(state, entry.second, "runtime closed while the attempt was in flight",
                          now);
    }
  }
  // Pending reservations release exactly once; committed partitions keep their
  // authoritative capacity.
  for (auto& entry : state.reservations) {
    PartitionReservation& reservation = entry.second;
    if (!reservation.holds_capacity()) {
      continue;
    }
    const std::string reason = "runtime closed before the reservation was committed";
    const Status fenced = fence_reservation_locked(state, reservation, reason, now);
    if (!fenced.ok()) {
      record_event(state, ExplanationCode::AccountingViolation, reservation.id.str(),
                   to_string(fenced.error()));
    }
    reservation.lifecycle = ReservationLifecycle::Released;
  }
  for (auto& entry : state.workers) {
    WorkerRecord& worker = entry.second;
    worker.alive = false;
  }
  bool accounting_closed = true;
  std::string violation;
  for (const auto& entry : state.ledgers) {
    const Status valid = entry.second.validate();
    if (!valid.ok()) {
      accounting_closed = false;
      violation = to_string(valid.error());
      break;
    }
  }
  state.closed = true;
  state.closed_at_ms = now;
  bump_state_generation(state);
  record_event(state, ExplanationCode::Shutdown, state.instance_id,
               "runtime closed and accounting returned to a valid baseline");
  if (!accounting_closed) {
    return failure(ErrorCode::CorruptState,
                   "capacity accounting does not close after shutdown", violation);
  }
  return success();
}

Status PartitionFabric::reopen() {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  impl_->state.closed = false;
  impl_->state.opened_at_ms = impl_->now();
  bump_state_generation(impl_->state);
  record_event(impl_->state, ExplanationCode::Shutdown, impl_->state.instance_id,
               "runtime reopened for a new operating session");
  return success();
}

Status PartitionFabric::verify_accounting() const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  for (const auto& entry : impl_->state.ledgers) {
    const Status status = entry.second.validate();
    if (!status.ok()) {
      return failure(ErrorCode::CorruptState,
                     "capacity accounting does not close for accelerator " +
                         std::to_string(entry.first),
                     to_string(status.error()));
    }
  }
  return success();
}

// ---------------------------------------------------------------------------
// Policy
// ---------------------------------------------------------------------------

Status PartitionFabric::set_policy(const PlanningPolicy& policy) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const Status valid = policy.validate();
  if (!valid.ok()) {
    return valid;
  }
  FabricState& state = impl_->state;
  if (policy.name.size() > state.limits.max_name_bytes || !is_valid_utf8(policy.name)) {
    return failure(ErrorCode::InvalidArgument, "policy name is too long or not valid UTF-8");
  }
  const Result<PolicyGeneration> next = state.policy_generation.next();
  if (!next.ok()) {
    return next.error();
  }
  state.policy = policy;
  state.policy_generation = next.value();
  state.policy.generation = next.value();
  // Plans built under the previous policy are invalidated; active reservations
  // keep their capacity but must be revalidated before they mutate hardware.
  for (auto& entry : state.plans) {
    if (entry.second.binding.policy_generation != state.policy_generation) {
      entry.second.terminal = true;
      entry.second.explanation.add(ExplanationCode::PolicyGenerationChanged, entry.second.id.str(),
                                   "policy changed after this plan was built");
    }
  }
  bump_state_generation(state);
  record_event(state, ExplanationCode::PolicyGenerationChanged, "policy",
               state.policy.name + " generation=" + std::to_string(state.policy_generation.value()));
  return success();
}

PlanningPolicy PartitionFabric::policy() const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  return impl_->state.policy;
}

// ---------------------------------------------------------------------------
// Registration
// ---------------------------------------------------------------------------

Status PartitionFabric::register_profile(const PartitionProfile& profile) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const Status status = check_open(state);
  if (!status.ok()) {
    return status;
  }
  const Status valid = profile.validate(state.limits);
  if (!valid.ok()) {
    return valid;
  }
  const auto existing = state.profiles.find(profile.id.value());
  if (existing != state.profiles.end() &&
      (existing->second.generation > profile.generation ||
       (existing->second.generation == profile.generation &&
        existing->second.name != profile.name))) {
    return failure(ErrorCode::GenerationRegression,
                   "profile republication would regress the profile generation", profile.name);
  }
  if (state.profiles.size() >= state.limits.max_profiles && existing == state.profiles.end()) {
    return failure(ErrorCode::LimitExceeded, "profile registry is full");
  }
  state.profiles[profile.id.value()] = profile;
  for (const PartitionProfileId excluded : profile.mutually_exclusive_with) {
    const auto other = state.profiles.find(excluded.value());
    if (other == state.profiles.end()) {
      continue;
    }
    // An exclusion is mirrored once: a repeated or an endless list would make
    // the other profile invalid. Conflicts are found from either side.
    std::vector<PartitionProfileId>& mirrored = other->second.mutually_exclusive_with;
    if (std::find(mirrored.begin(), mirrored.end(), profile.id) == mirrored.end() &&
        mirrored.size() < state.limits.max_profile_exclusions) {
      mirrored.push_back(profile.id);
    }
  }
  bump_state_generation(state);
  record_event(state, ExplanationCode::CapabilityGenerationChanged, profile.name,
               "profile registered for backend " + profile.backend);
  return success();
}

namespace {

bool same_profile_geometry(const PartitionProfile& lhs, const PartitionProfile& rhs) {
  return lhs.resources == rhs.resources && lhs.compute_slice_count == rhs.compute_slice_count &&
         lhs.memory_slice_count == rhs.memory_slice_count &&
         lhs.vendor_native == rhs.vendor_native && lhs.max_multiplicity == rhs.max_multiplicity;
}

/// True when another accelerator with current evidence publishes the profile.
bool profile_published_elsewhere(const FabricState& state, const PartitionProfileId& profile,
                                 const AcceleratorId& accelerator) {
  return std::any_of(state.accelerators.begin(), state.accelerators.end(), [&](const auto& entry) {
    return entry.second.id != accelerator && entry.second.evidence.is_observed() &&
           entry.second.capability.supports_profile(profile);
  });
}

}  // namespace

Result<AcceleratorId> PartitionFabric::register_backend_accelerator(
    const BackendAccelerator& accelerator) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const Status status = check_open(state);
  if (!status.ok()) {
    return status.error();
  }
  const Status valid = validate_backend_accelerator(accelerator, state.limits);
  if (!valid.ok()) {
    return valid.error();
  }
  const std::uint64_t now = impl_->now();
  const auto known = state.key_index.find(accelerator.stable_key);
  const AcceleratorRecord* previous =
      known != state.key_index.end() ? state.find_accelerator(known->second) : nullptr;
  const bool existing = previous != nullptr;
  if (!existing && state.accelerators.size() >= state.limits.max_accelerators) {
    return make_error(ErrorCode::LimitExceeded, "accelerator registry is full");
  }
  const AcceleratorId id = existing ? previous->id : AcceleratorId::from_value(state.ids.raw());

  // Everything the publication could be refused for is decided before anything
  // is stored, so that a refused publication leaves no trace.
  std::set<std::uint64_t> added_profiles;
  bool geometry_changed = false;
  for (const PartitionProfile& profile : accelerator.profiles) {
    const Status profile_status = profile.validate(state.limits);
    if (!profile_status.ok()) {
      return profile_status.error();
    }
    const auto registered = state.profiles.find(profile.id.value());
    if (registered == state.profiles.end()) {
      added_profiles.insert(profile.id.value());
      continue;
    }
    if (same_profile_geometry(registered->second, profile)) {
      continue;
    }
    if (profile_published_elsewhere(state, profile.id, id)) {
      return make_error(ErrorCode::AlreadyExists,
                        "profile identity is already published with another geometry",
                        profile.name);
    }
    geometry_changed = true;
  }
  if (state.profiles.size() + added_profiles.size() > state.limits.max_profiles) {
    return make_error(ErrorCode::LimitExceeded, "profile registry is full");
  }

  AcceleratorRecord record = existing ? *previous : AcceleratorRecord{};
  bool device_reset = false;
  if (existing && previous->boot_id.valid() && accelerator.boot_id.valid() &&
      previous->boot_id != accelerator.boot_id) {
    const Result<AcceleratorGeneration> next = previous->generation.next();
    if (!next.ok()) {
      return next.error();
    }
    record.generation = next.value();
    record.capability.device_generation = next.value();
    device_reset = true;
  }
  if (!existing) {
    record.generation = AcceleratorGeneration::first();
    record.registered_at_ms = now;
    record.health.state = accelerator.provenance == EvidenceProvenance::Synthetic
                              ? HealthState::Healthy
                              : HealthState::Unknown;
  }
  record.id = id;
  record.backend = accelerator.backend;
  record.identifiers = accelerator.identifiers;
  record.physical_totals = accelerator.physical_totals;
  if (accelerator.boot_id.valid() || !existing) {
    record.boot_id = accelerator.boot_id;
  }
  record.locality = accelerator.locality;
  record.topology_generation = accelerator.capability.topology_generation;
  record.provenance = accelerator.provenance;
  record.unsupported_reason = accelerator.unsupported_reason;
  record.updated_at_ms = now;
  EvidenceGeneration evidence_generation = EvidenceGeneration::first();
  if (existing && previous->evidence.generation.known()) {
    const Result<EvidenceGeneration> next = previous->evidence.generation.next();
    if (!next.ok()) {
      return next.error();
    }
    evidence_generation = next.value();
  }
  record.evidence = accelerator.evidence;
  ensure_evidence(record.evidence, accelerator.provenance,
                  accelerator.backend.empty() ? "backend" : accelerator.backend,
                  state.policy.max_evidence_age_ms == 0 ? 30'000 : state.policy.max_evidence_age_ms,
                  now, evidence_generation);

  PartitionCapability capability = accelerator.capability;
  capability.accelerator = id;
  capability.device_generation = record.generation;
  if (!capability.generation.known()) {
    // The backend made no determination; it is published as unknown.
    capability.generation = CapabilityGeneration::first();
  }
  if (!capability.evidence.is_observed()) {
    capability.evidence = record.evidence;
  }
  const Status capability_valid = capability.validate(state.limits);
  if (!capability_valid.ok()) {
    return capability_valid.error();
  }
  const Status record_valid = record.validate(state.limits);
  if (!record_valid.ok()) {
    return record_valid.error();
  }
  const CapacityLedger* current = state.find_ledger(id);
  const bool totals_changed = current == nullptr || current->total() != record.physical_totals;
  CapacityLedger ledger;
  if (totals_changed && !device_reset) {
    const Status rebuilt = rebuild_ledger(state, id, record.physical_totals, ledger, nullptr);
    if (!rebuilt.ok()) {
      return rebuilt.error();
    }
  }

  if (!existing) {
    const Result<AcceleratorId> allocated = state.ids.allocate<AcceleratorId>();
    if (!allocated.ok()) {
      return allocated.error();
    }
    state.key_index[accelerator.stable_key] = id;
    state.stable_keys[id.value()] = accelerator.stable_key;
  }
  // Profiles published by the backend are registered before capability is
  // published, because capability references them by identity.
  for (const PartitionProfile& profile : accelerator.profiles) {
    state.profiles[profile.id.value()] = profile;
  }
  state.accelerators[id.value()] = record;
  if (device_reset) {
    device_reset_locked(state, id, "device incarnation changed", now);
    record_event(state, ExplanationCode::ReconciledDeviceReset, id.str(),
                 "device incarnation advanced to " + accelerator.boot_id.hex());
  }
  if (totals_changed) {
    if (device_reset) {
      std::vector<PartitionId> unattributed;
      const Status rebuilt =
          rebuild_ledger(state, id, record.physical_totals, ledger, &unattributed);
      if (!rebuilt.ok()) {
        return rebuilt.error();
      }
      for (const PartitionId partition_id : unattributed) {
        state.partitions.at(partition_id.value()).held_bucket.reset();
      }
    }
    state.ledgers[id.value()] = ledger;
  }
  const Result<CapabilityGeneration> published =
      publish_capability_locked(state, id, capability, now, device_reset || geometry_changed);
  if (!published.ok()) {
    return published.error();
  }
  bump_state_generation(state);
  return id;
}

Result<CapabilityGeneration> publish_capability_locked(FabricState& state,
                                                       const AcceleratorId& accelerator_id,
                                                       PartitionCapability capability,
                                                       std::uint64_t now_ms,
                                                       bool force_new_generation) {
  AcceleratorRecord* record = state.find_accelerator(accelerator_id);
  if (record == nullptr) {
    return make_error(ErrorCode::NotFound, "accelerator is not registered", accelerator_id.str());
  }
  capability.accelerator = accelerator_id;
  if (!capability.device_generation.known()) {
    capability.device_generation = record->generation;
  }
  if (capability.device_generation != record->generation) {
    return make_error(ErrorCode::StaleGeneration,
                      "capability was published against a different device generation",
                      accelerator_id.str());
  }
  const Status valid = capability.validate(state.limits);
  if (!valid.ok()) {
    return valid.error();
  }
  if (!capability.evidence.is_observed()) {
    capability.evidence = record->evidence;
  }
  ensure_evidence(capability.evidence, record->provenance, record->backend,
                  state.policy.max_evidence_age_ms == 0 ? 30'000 : state.policy.max_evidence_age_ms,
                  now_ms, capability.evidence.generation.known()
                              ? capability.evidence.generation
                              : EvidenceGeneration::first());

  const bool changed = force_new_generation ||
                       !record->capability.generation.known() ||
                       !record->capability.same_capability_as(capability);
  if (!changed) {
    // The same capability was observed again: only its evidence is newer.
    record->capability.evidence = capability.evidence;
    record->capability.device_generation = capability.device_generation;
    return record->capability.generation;
  }

  CapabilityGeneration generation = CapabilityGeneration::first();
  if (record->capability.generation.known()) {
    const Result<CapabilityGeneration> next = record->capability.generation.next();
    if (!next.ok()) {
      return next.error();
    }
    generation = next.value();
  }
  capability.generation = generation;
  record->capability = capability;
  record->topology_generation = capability.topology_generation;
  record->updated_at_ms = now_ms;

  // Plans and reservations that depended on the previous capability are fenced.
  for (auto& entry : state.reservations) {
    PartitionReservation& reservation = entry.second;
    if (reservation.accelerator != accelerator_id ||
        reservation_is_terminal(reservation.lifecycle) ||
        reservation.capability_generation == generation) {
      continue;
    }
    const Status fenced = fence_reservation_locked(
        state, reservation, "capability generation changed before the reservation was committed",
        now_ms);
    if (!fenced.ok()) {
      record_event(state, ExplanationCode::AccountingViolation, reservation.id.str(),
                   to_string(fenced.error()));
    }
  }
  for (auto& entry : state.partitions) {
    PartitionRecord& partition = entry.second;
    if (partition.accelerator != accelerator_id || !occupies_device(partition.state)) {
      continue;
    }
    if (!capability.supports_profile(partition.profile) &&
        partition.state != PartitionState::RevalidationRequired) {
      const Status moved = transition_partition(
          state, partition, PartitionState::RevalidationRequired,
          "capability no longer publishes the partition profile");
      if (!moved.ok()) {
        record_event(state, ExplanationCode::RevalidationRequired, partition.id.str(),
                     to_string(moved.error()));
      }
    }
  }
  record_event(state, ExplanationCode::CapabilityGenerationChanged, accelerator_id.str(),
               "capability generation=" + std::to_string(generation.value()) +
                   " support=" + to_string(capability.support));
  bump_state_generation(state);
  return generation;
}

Result<CapabilityGeneration> PartitionFabric::publish_capability(
    const PartitionCapability& capability) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const Status status = check_open(impl_->state);
  if (!status.ok()) {
    return status.error();
  }
  return publish_capability_locked(impl_->state, capability.accelerator, capability, impl_->now(),
                                   false);
}

Status PartitionFabric::register_accelerator(const AcceleratorRecord& record) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const Status status = check_open(state);
  if (!status.ok()) {
    return status;
  }
  const Status valid = record.validate(state.limits);
  if (!valid.ok()) {
    return valid;
  }
  if (record.id.value() == UINT64_MAX) {
    return failure(ErrorCode::Overflow, "accelerator identity exhausts the identity space");
  }
  const std::uint64_t now = impl_->now();
  const AcceleratorRecord* previous = state.find_accelerator(record.id);
  const bool known = previous != nullptr;
  if (known && record.generation < previous->generation) {
    return failure(ErrorCode::GenerationRegression,
                   "accelerator registration would regress the device generation", record.id.str());
  }
  const bool boot_changed = known && previous->boot_id.valid() && record.boot_id.valid() &&
                            previous->boot_id != record.boot_id;
  if (boot_changed && record.generation == previous->generation) {
    return failure(ErrorCode::GenerationRegression,
                   "a new device incarnation must advance the device generation", record.id.str());
  }
  if (!known && state.accelerators.size() >= state.limits.max_accelerators) {
    return failure(ErrorCode::LimitExceeded, "accelerator registry is full");
  }
  const bool device_reset = known && record.generation != previous->generation;
  const CapacityLedger* current = state.find_ledger(record.id);
  const bool totals_changed = current == nullptr || current->total() != record.physical_totals;
  CapacityLedger ledger;
  if (totals_changed) {
    const Status rebuilt =
        rebuild_ledger(state, record.id, record.physical_totals, ledger, nullptr);
    if (!rebuilt.ok()) {
      return rebuilt;
    }
  }
  AcceleratorRecord stored = record;
  PartitionCapability published_capability = record.capability;
  if (known) {
    // The registered capability stays in place until the publication below has
    // decided whether it changed; replacing it here would hide the change.
    stored.capability = previous->capability;
    stored.capability.device_generation = record.generation;
    if (!published_capability.generation.known() && previous->capability.generation.known()) {
      published_capability = PartitionCapability{};
      published_capability.generation = CapabilityGeneration::first();
      published_capability.device_generation = record.generation;
    }
  }
  state.accelerators[record.id.value()] = stored;
  if (totals_changed) {
    state.ledgers[record.id.value()] = ledger;
  }
  if (record.id.value() >= state.ids.raw()) {
    // The identity was chosen by the caller: it must never be handed out again.
    (void)state.ids.restore_floor(record.id.value() + 1);
  }
  if (device_reset) {
    device_reset_locked(state, record.id, "device incarnation changed", now);
  }
  if (published_capability.generation.known()) {
    const Result<CapabilityGeneration> published = publish_capability_locked(
        state, record.id, published_capability, now, device_reset);
    if (!published.ok()) {
      return published.error();
    }
  }
  bump_state_generation(state);
  return success();
}

Status PartitionFabric::update_health(const AcceleratorId& accelerator,
                                      const HealthEvidence& health) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  AcceleratorRecord* record = state.find_accelerator(accelerator);
  if (record == nullptr) {
    return failure(ErrorCode::NotFound, "accelerator is not registered", accelerator.str());
  }
  record->health = health;
  if (!record->health.stamp.is_observed() && record->health.state != HealthState::Unknown) {
    record->health.stamp = record->evidence;
    record->health.stamp.source = health.source.empty() ? "health-provider" : health.source;
  }
  bump_state_generation(state);
  record_event(state, ExplanationCode::RankingFactor, accelerator.str(),
               std::string("health=") + to_string(health.state));
  return success();
}

Status PartitionFabric::mark_evidence_stale(const AcceleratorId& accelerator, std::string reason) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  AcceleratorRecord* record = state.find_accelerator(accelerator);
  if (record == nullptr) {
    return failure(ErrorCode::NotFound, "accelerator is not registered", accelerator.str());
  }
  record->evidence.observed = false;
  record->evidence.ttl_ms = 0;
  record->health.state = HealthState::Unknown;
  record->health.stamp.observed = false;
  for (auto& entry : state.plans) {
    if (entry.second.binding.accelerator == accelerator) {
      entry.second.terminal = true;
    }
  }
  bump_state_generation(state);
  record_event(state, ExplanationCode::RejectedStaleEvidence, accelerator.str(),
               reason.empty() ? "evidence marked stale by the operator" : reason);
  return success();
}

Status PartitionFabric::discover(AcceleratorBackend& backend, std::vector<AcceleratorId>* found) {
  Result<std::vector<BackendAccelerator>> result = backend.discover();
  if (!result.ok()) {
    return failure(ErrorCode::BackendFailure, "backend discovery failed",
                   to_string(result.error()));
  }
  std::vector<AcceleratorId> discovered;
  for (const BackendAccelerator& accelerator : result.value()) {
    const Result<AcceleratorId> registered = register_backend_accelerator(accelerator);
    if (registered.ok()) {
      discovered.push_back(registered.value());
    } else {
      std::lock_guard<std::mutex> lock(impl_->mutex);
      record_event(impl_->state, ExplanationCode::CandidateRejected, accelerator.stable_key,
                   to_string(registered.error()));
    }
  }
  if (found != nullptr) {
    *found = discovered;
  }
  return success();
}

// ---------------------------------------------------------------------------
// Queries
// ---------------------------------------------------------------------------

std::shared_ptr<const FabricSnapshot> PartitionFabric::snapshot() const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const Result<SnapshotGeneration> next = state.snapshot_generation.next();
  if (next.ok()) {
    state.snapshot_generation = next.value();
  }
  std::shared_ptr<const FabricSnapshot> snapshot = build_snapshot(state, impl_->now());
  impl_->snapshots.push_back(snapshot);
  while (impl_->snapshots.size() > impl_->snapshot_retention) {
    impl_->snapshots.erase(impl_->snapshots.begin());
  }
  return snapshot;
}

Result<AcceleratorRecord> PartitionFabric::accelerator(const AcceleratorId& id) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const AcceleratorRecord* record = impl_->state.find_accelerator(id);
  if (record == nullptr) {
    return make_error(ErrorCode::NotFound, "accelerator is not registered", id.str());
  }
  return *record;
}

Result<PartitionRecord> PartitionFabric::partition(const PartitionId& id) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const PartitionRecord* record = impl_->state.find_partition(id);
  if (record == nullptr) {
    return make_error(ErrorCode::NotFound, "partition is not known", id.str());
  }
  return *record;
}

Result<CapacityLedger> PartitionFabric::ledger(const AcceleratorId& id) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const CapacityLedger* found = impl_->state.find_ledger(id);
  if (found == nullptr) {
    return make_error(ErrorCode::NotFound, "accelerator has no ledger", id.str());
  }
  return *found;
}

Result<PartitionPlan> PartitionFabric::plan_by_id(const PartitionPlanId& id) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const auto it = impl_->state.plans.find(id.value());
  if (it == impl_->state.plans.end()) {
    return make_error(ErrorCode::NotFound, "plan is not known", id.str());
  }
  return it->second;
}

Result<PartitionReservation> PartitionFabric::reservation(
    const PartitionReservationId& id) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const PartitionReservation* found = impl_->state.find_reservation(id);
  if (found == nullptr) {
    return make_error(ErrorCode::NotFound, "reservation is not known", id.str());
  }
  return *found;
}

Result<PartitionAttempt> PartitionFabric::attempt(const PartitionAttemptId& id) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const PartitionAttempt* found = impl_->state.find_attempt(id);
  if (found == nullptr) {
    return make_error(ErrorCode::NotFound, "attempt is not known", id.str());
  }
  return *found;
}

Result<PartitionAssignment> PartitionFabric::assignment(
    const PartitionAssignmentId& id) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const auto it = impl_->state.assignments.find(id.value());
  if (it == impl_->state.assignments.end()) {
    return make_error(ErrorCode::NotFound, "assignment is not known", id.str());
  }
  return it->second;
}

Status PartitionFabric::bind_accelerator_worker(const AcceleratorId& accelerator,
                                               const WorkerId& worker,
                                               const WorkerBootId& worker_boot) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const WorkerRecord* record = state.find_worker(worker);
  if (record == nullptr) {
    return failure(ErrorCode::StaleWorker, "worker is not registered", worker.str());
  }
  if (record->boot != worker_boot) {
    return failure(ErrorCode::StaleWorker, "worker incarnation is not current",
                   worker_boot.hex());
  }
  if (record->fenced) {
    return failure(ErrorCode::Fenced, "worker incarnation is fenced", worker_boot.hex());
  }
  if (state.find_accelerator(accelerator) == nullptr) {
    return failure(ErrorCode::NotFound, "accelerator is not registered", accelerator.str());
  }
  state.accelerator_owner[accelerator.value()] = *record;
  return success();
}

Result<WorkerRecord> PartitionFabric::accelerator_worker(const AcceleratorId& accelerator) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const auto it = impl_->state.accelerator_owner.find(accelerator.value());
  if (it == impl_->state.accelerator_owner.end()) {
    return make_error(ErrorCode::NotFound,
                      "no worker incarnation has published this accelerator",
                      accelerator.str());
  }
  // The binding names the incarnation; whether it still has authority is what
  // the worker registry says now, not what it said when the device was bound.
  if (!worker_is_current(impl_->state, it->second.id, it->second.boot)) {
    return make_error(ErrorCode::StaleWorker,
                      "the worker incarnation that owned the device is gone",
                      it->second.boot.hex());
  }
  return impl_->state.workers.at(it->second.id.value());
}

Result<WorkerId> PartitionFabric::allocate_worker_id() {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  return impl_->state.ids.allocate<WorkerId>();
}

Result<std::string> PartitionFabric::accelerator_key(const AcceleratorId& id) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const auto it = impl_->state.stable_keys.find(id.value());
  if (it == impl_->state.stable_keys.end()) {
    return make_error(ErrorCode::NotFound, "accelerator has no backend key", id.str());
  }
  return it->second;
}

std::vector<FabricEvent> PartitionFabric::events(std::size_t max_events) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  std::vector<FabricEvent> out;
  const std::deque<FabricEvent>& events = impl_->state.events;
  const std::size_t count = std::min(max_events, events.size());
  out.reserve(count);
  for (std::size_t index = events.size() - count; index < events.size(); ++index) {
    out.push_back(events[index]);
  }
  return out;
}

std::vector<AcceleratorId> PartitionFabric::accelerator_ids() const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  std::vector<AcceleratorId> out;
  for (const auto& entry : impl_->state.accelerators) {
    out.push_back(entry.second.id);
  }
  return out;
}

Result<FragmentationReport> PartitionFabric::analyze_fragmentation(
    const AcceleratorId& accelerator_id, const PartitionRequest& request) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const FabricState& state = impl_->state;
  const AcceleratorRecord* record = state.find_accelerator(accelerator_id);
  if (record == nullptr) {
    return make_error(ErrorCode::NotFound, "accelerator is not registered", accelerator_id.str());
  }
  const CapacityLedger* capacity = state.find_ledger(accelerator_id);
  if (capacity == nullptr) {
    return make_error(ErrorCode::NotFound, "accelerator has no capacity ledger",
                      accelerator_id.str());
  }
  return analyze_fragmentation_impl(state, *record, *capacity, request, impl_->now());
}

// ---------------------------------------------------------------------------
// Planning
// ---------------------------------------------------------------------------

Result<PartitionPlan> PartitionFabric::plan(const PartitionRequest& request) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const Status status = check_open(state);
  if (!status.ok()) {
    return status.error();
  }
  const std::uint64_t now = impl_->now();
  expire_reservations_locked(state, now);
  const std::uint64_t digest = request_digest(request);
  for (const auto& entry : state.plans) {
    const PartitionPlan& existing = entry.second;
    if (!existing.terminal && existing.request_digest == digest &&
        existing.binding.policy_generation == state.policy_generation) {
      const Status binding = validate_plan_binding(state, existing, now, false);
      if (binding.ok()) {
        record_event(state, ExplanationCode::RejectedDuplicateRequest, existing.id.str(),
                     "identical request is already planned against current state");
        return existing;
      }
    }
  }
  const Status room = make_room_for_plan(state, now);
  if (!room.ok()) {
    return room.error();
  }
  PartitionPlan plan = build_plan(state, request, now);
  const Result<PartitionPlanId> id = state.ids.allocate<PartitionPlanId>();
  if (!id.ok()) {
    return id.error();
  }
  plan.id = id.value();
  plan.generation = PartitionPlanGeneration::first();
  state.plans[plan.id.value()] = plan;
  record_event(state, plan.feasible() ? ExplanationCode::PlanFeasibleNow
                                      : ExplanationCode::PlanNoEligibleAccelerator,
               plan.id.str(), plan.describe());
  return plan;
}

Result<PartitionPlan> PartitionFabric::plan_on(const AcceleratorId& accelerator_id,
                                               const PartitionRequest& request) {
  PartitionRequest scoped = request;
  scoped.selector.allowed = {accelerator_id};
  scoped.selector.excluded.clear();
  Result<PartitionPlan> planned = plan(scoped);
  if (!planned.ok()) {
    return planned;
  }
  if (!planned.value().feasible() && planned.value().binding.accelerator != accelerator_id) {
    return make_error(ErrorCode::NotFound, "plan was not produced for the requested accelerator",
                      accelerator_id.str());
  }
  return planned;
}

Result<PartitionPlan> PartitionFabric::plan_reconfiguration(
    const AcceleratorId& accelerator_id, const std::vector<PlannedPartition>& desired,
    const PartitionRequest& context) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const Status status = check_open(state);
  if (!status.ok()) {
    return status.error();
  }
  const std::uint64_t now = impl_->now();
  expire_reservations_locked(state, now);
  const Status room = make_room_for_plan(state, now);
  if (!room.ok()) {
    return room.error();
  }
  PartitionPlan plan = build_reconfiguration_plan(state, accelerator_id, desired, context, now);
  const Result<PartitionPlanId> id = state.ids.allocate<PartitionPlanId>();
  if (!id.ok()) {
    return id.error();
  }
  plan.id = id.value();
  plan.generation = PartitionPlanGeneration::first();
  state.plans[plan.id.value()] = plan;
  record_event(state, ExplanationCode::ReconfigurationPlanned, plan.id.str(), plan.describe());
  return plan;
}

Status PartitionFabric::discard_plan(const PartitionPlanId& plan_id) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  auto it = impl_->state.plans.find(plan_id.value());
  if (it == impl_->state.plans.end()) {
    return failure(ErrorCode::NotFound, "plan is not known", plan_id.str());
  }
  for (const auto& entry : impl_->state.reservations) {
    if (entry.second.plan == plan_id && !reservation_is_terminal(entry.second.lifecycle)) {
      return failure(ErrorCode::ReservationConflict,
                     "the plan is reserved; release its reservation instead",
                     entry.second.id.str());
    }
  }
  it->second.terminal = true;
  bump_state_generation(impl_->state);
  return success();
}

// ---------------------------------------------------------------------------
// Mutation plumbing
// ---------------------------------------------------------------------------

namespace {

/// True while a physical attempt may have used what the reservation holds.
bool reservation_in_flight(const FabricState& state, const PartitionReservation& reservation) {
  if (reservation_attempt_unsettled(state, reservation)) {
    return true;
  }
  if (reservation.destructive) {
    return false;
  }
  return std::any_of(reservation.partitions.begin(), reservation.partitions.end(),
                     [&state](const PartitionId partition_id) {
                       const PartitionRecord* record = state.find_partition(partition_id);
                       return record != nullptr && record->held_bucket.has_value() &&
                              record->state != PartitionState::Reserved;
                     });
}

/// Hands back exactly once what a reservation holds that no attempt can have
/// used: the reserved partitions of a creation, or the net additional capacity
/// of a destructive change, whose resources are empty from then on.
Status return_reservation_capacity(FabricState& state, PartitionReservation& reservation,
                                   const std::string& reason, std::uint64_t now_ms) {
  CapacityLedger* ledger = state.find_ledger(reservation.accelerator);
  if (ledger == nullptr) {
    return failure(ErrorCode::CorruptState, "reservation has no capacity ledger");
  }
  if (reservation.resources.empty()) {
    return success();
  }
  const Status released = ledger->release_reserved(reservation.resources);
  if (!released.ok()) {
    return released;
  }
  if (reservation.destructive) {
    reservation.resources = ResourceVector{};
    return success();
  }
  for (const PartitionId partition_id : reservation.partitions) {
    PartitionRecord* record = state.find_partition(partition_id);
    if (record == nullptr || record->state != PartitionState::Reserved) {
      continue;
    }
    record->held_bucket.reset();
    supersede_partition_generation(state, *record);
    record->state = PartitionState::Retired;
    record->last_transition_at_ms = now_ms;
    record->last_transition_reason = reason;
  }
  return success();
}

/// Reservation release and fencing are implemented as state operations so that
/// already-locked callers never re-enter the runtime mutex.
Status release_reservation_locked(FabricState& state, PartitionReservation& reservation,
                                  std::string reason, std::uint64_t now_ms) {
  if (reservation_is_terminal(reservation.lifecycle)) {
    return failure(ErrorCode::StaleReservation, "reservation is already terminal",
                   std::string(reservation.id.str()) + " is " +
                       to_string(reservation.lifecycle));
  }
  // A physical attempt that may already have been dispatched must be reconciled
  // before its capacity is handed back: releasing it here would hand out
  // capacity that a real partition may already own.
  if (reservation_in_flight(state, reservation)) {
    return failure(ErrorCode::ReconciliationRequired,
                   "reservation cannot be released while a physical attempt is in flight",
                   reservation.id.str());
  }
  const Status released = return_reservation_capacity(
      state, reservation, "reservation released before creation", now_ms);
  if (!released.ok()) {
    return released;
  }
  reservation.lifecycle = ReservationLifecycle::Released;
  reservation.reason = std::move(reason);
  reservation.updated_at_ms = now_ms;
  bump_state_generation(state);
  record_event(state, ExplanationCode::ReleaseAccepted, reservation.id.str(), reservation.reason);
  return success();
}

/// Takes a reservation's authority away. What an attempt in flight may have
/// used stays held until reconciliation proves otherwise.
Status fence_reservation_locked(FabricState& state, PartitionReservation& reservation,
                                std::string reason, std::uint64_t now_ms) {
  if (reservation_is_terminal(reservation.lifecycle)) {
    return failure(ErrorCode::StaleReservation, "reservation is already terminal",
                   to_string(reservation.lifecycle));
  }
  if (!reservation_in_flight(state, reservation)) {
    const Status released = return_reservation_capacity(
        state, reservation, "reservation fenced: " + reason, now_ms);
    if (!released.ok()) {
      return released;
    }
  }
  reservation.lifecycle = ReservationLifecycle::Fenced;
  reservation.reason = std::move(reason);
  reservation.updated_at_ms = now_ms;
  bump_state_generation(state);
  record_event(state, ExplanationCode::StaleReservationRejected, reservation.id.str(),
               reservation.reason);
  return success();
}

/// Classifies an attempt whose acknowledgement will not be accepted any more:
/// its outcome is unknown, its reservation loses authority and the partitions
/// it may have changed wait for reconciliation.
void lose_attempt_locked(FabricState& state, PartitionAttempt& attempt, std::string detail,
                         std::uint64_t now_ms) {
  attempt.state = AttemptState::OutcomeUnknown;
  attempt.settled_at_ms = now_ms;
  attempt.detail = std::move(detail);
  PartitionReservation* reservation = state.find_reservation(attempt.reservation);
  if (reservation != nullptr && !reservation_is_terminal(reservation->lifecycle)) {
    reservation->lifecycle = ReservationLifecycle::Fenced;
    reservation->reason = attempt.detail;
    reservation->updated_at_ms = now_ms;
  }
  for (const PartitionId partition_id : attempt.partitions) {
    PartitionRecord* partition = state.find_partition(partition_id);
    if (partition == nullptr || !occupies_device(partition->state)) {
      continue;
    }
    const Status moved = transition_partition(state, *partition,
                                              PartitionState::RevalidationRequired, attempt.detail);
    if (!moved.ok()) {
      record_event(state, ExplanationCode::OutcomeUnknown, partition->id.str(),
                   to_string(moved.error()));
    }
  }
  note_layout_change(state, attempt.accelerator);
  record_event(state, ExplanationCode::OutcomeUnknown, attempt.id.str(), attempt.detail);
}

/// A reservation that outlived its validity can never be executed, so what it
/// holds goes back instead of staying out of reach for ever.
void expire_reservations_locked(FabricState& state, std::uint64_t now_ms) {
  for (auto& entry : state.reservations) {
    PartitionReservation& reservation = entry.second;
    if (!reservation.holds_capacity() || reservation.expires_at_ms == 0 ||
        now_ms <= reservation.expires_at_ms || reservation_in_flight(state, reservation)) {
      continue;
    }
    if (fence_reservation_locked(state, reservation, "reservation expired", now_ms).ok()) {
      reservation.lifecycle = ReservationLifecycle::Expired;
      record_event(state, ExplanationCode::ReservationExpired, reservation.id.str(),
                   reservation.reason);
    }
  }
}

/// Fences a worker incarnation: its reservations lose authority and every
/// attempt it owned becomes an explicit unknown outcome.
Status fence_worker_locked(FabricState& state, const WorkerId& worker, const WorkerBootId& boot,
                           std::uint64_t now_ms, std::string reason) {
  WorkerRecord* record = state.find_worker(worker);
  if (record == nullptr) {
    return failure(ErrorCode::NotFound, "worker is not registered", worker.str());
  }
  if (record->boot != boot) {
    record_event(state, ExplanationCode::StaleWorkerRejected, worker.str(),
                 "fence request targets a superseded boot identity");
    return success();
  }
  record->fenced = true;
  record->alive = false;
  record->fenced_at_ms = now_ms;
  record->fence_reason = reason;
  state.fenced_boots[worker.value()].insert(boot.value());
  for (auto& entry : state.attempts) {
    PartitionAttempt& attempt = entry.second;
    if (attempt_in_flight(attempt) && attempt.worker == worker && attempt.worker_boot == boot) {
      lose_attempt_locked(state, attempt,
                          "worker incarnation died or was fenced before acknowledging", now_ms);
    }
  }
  for (auto& entry : state.reservations) {
    PartitionReservation& reservation = entry.second;
    if (!reservation_is_terminal(reservation.lifecycle) &&
        is_worker_bound(reservation, worker, boot)) {
      (void)fence_reservation_locked(state, reservation,
                                     "owning worker incarnation was fenced: " + reason, now_ms);
    }
  }
  bump_state_generation(state);
  record_event(state, ExplanationCode::WorkerFenced, worker.str(), reason);
  return success();
}

/// Destruction is only safe when nothing authoritative still occupies the
/// partition. The runtime owns the partition-side drain gate; it never claims
/// to have migrated the workload.
bool destruction_safe(const FabricState& state, const PartitionRecord& record) {
  if (record.drain.destructive_safe()) {
    return true;
  }
  if (record.drain.state == DrainState::Draining ||
      record.drain.state == DrainState::DrainBlocked) {
    return false;
  }
  for (const auto& entry : state.assignments) {
    if (entry.second.partition == record.id) {
      return false;
    }
  }
  return record.assignment_state != AssignmentState::Assigned;
}

/// Checks every authority a reservation was derived from immediately before a
/// physical mutation. A reservation that fails is fenced.
Status revalidate_reservation_locked(FabricState& state, PartitionReservation& reservation,
                                     std::uint64_t now_ms) {
  const auto plan = state.plans.find(reservation.plan.value());
  Status status = success();
  bool expired = reservation.expires_at_ms != 0 && now_ms > reservation.expires_at_ms;
  if (plan == state.plans.end()) {
    status = failure(ErrorCode::StalePlan, "the plan behind this reservation is gone");
  } else if (reservation.policy_generation != state.policy_generation) {
    status = failure(ErrorCode::PolicyChanged,
                     "policy generation changed before the mutation was dispatched");
  } else {
    const PlanBinding& binding = plan->second.binding;
    status = validate_binding_authority(state, binding, now_ms,
                                        state.policy.require_fresh_evidence);
    if (status.ok() && !reservation.destructive) {
      status = validate_binding_layout(state, binding);
    }
  }
  if (status.ok() && expired) {
    status = failure(ErrorCode::StaleReservation, "reservation expired before execution");
  }
  if (status.ok() && reservation.worker.valid() &&
      !worker_is_current(state, reservation.worker, reservation.worker_boot)) {
    status = failure(ErrorCode::StaleWorker,
                     "the worker incarnation that owns this reservation is not current",
                     reservation.worker_boot.hex());
  }
  if (!status.ok()) {
    if (plan != state.plans.end()) {
      plan->second.terminal = true;
    }
    const Status fenced =
        fence_reservation_locked(state, reservation, to_string(status.error()), now_ms);
    if (fenced.ok() && expired) {
      reservation.lifecycle = ReservationLifecycle::Expired;
    }
  }
  return status;
}

}  // namespace

void supersede_partition_generation(FabricState& state, PartitionRecord& record) {
  const Result<PartitionGeneration> next = record.generation.next();
  if (next.ok()) {
    if (record.generation.known()) {
      record.superseded_generations.push_back(record.generation);
    }
    record.generation = next.value();
  } else {
    record_event(state, ExplanationCode::StalePartitionGenerationRejected, record.id.str(),
                 "partition generation space is exhausted; the identity stays terminal");
  }
}

void stamp_partition_evidence(FabricState& state, PartitionRecord& record,
                              const AcceleratorRecord& accelerator, std::uint64_t now_ms,
                              EvidenceProvenance provenance, const std::string& source) {
  const Result<EvidenceGeneration> next = state.evidence_generation.next();
  if (next.ok()) {
    state.evidence_generation = next.value();
  }
  record.evidence.generation = state.evidence_generation;
  record.evidence.provenance = provenance;
  record.evidence.observed_at_ms = now_ms;
  record.evidence.ttl_ms =
      state.policy.max_evidence_age_ms == 0 ? 30'000 : state.policy.max_evidence_age_ms;
  record.evidence.source = source.empty() ? accelerator.backend : source;
  record.evidence.observed = true;
  record.provenance = provenance;
}

Result<PartitionAttempt> register_attempt_locked(FabricState& state,
                                                 PartitionReservation& reservation,
                                                 AttemptKind kind, const WorkerId& worker,
                                                 const WorkerBootId& worker_boot,
                                                 std::uint64_t now_ms) {
  if ((kind == AttemptKind::CreatePartition) == reservation.destructive) {
    return make_error(ErrorCode::InvalidRequest,
                      "the reservation does not authorise this kind of attempt",
                      reservation.id.str() + " " + to_string(kind));
  }
  if (reservation_attempt_unsettled(state, reservation)) {
    return make_error(ErrorCode::Busy, "the reservation already has an attempt in flight",
                      reservation.id.str());
  }
  if (reservation.worker.valid() && worker.valid() &&
      !is_worker_bound(reservation, worker, worker_boot)) {
    return make_error(ErrorCode::StaleWorker,
                      "the reservation is bound to another worker incarnation", worker_boot.hex());
  }
  if (state.attempts.size() >= state.limits.max_attempt_history) {
    prune_attempts(state);
    if (state.attempts.size() >= state.limits.max_attempt_history) {
      return make_error(ErrorCode::LimitExceeded, "physical attempt history is full");
    }
  }
  std::size_t pending = 0;
  for (const auto& entry : state.attempts) {
    if (!attempt_settled(entry.second.state)) {
      ++pending;
    }
  }
  if (pending >= state.limits.max_pending_attempts) {
    return make_error(ErrorCode::LimitExceeded, "too many physical attempts are in flight");
  }

  // Every partition is checked before the first one changes state, so that a
  // refused registration leaves all of them as they were.
  const PartitionState target = kind == AttemptKind::CreatePartition ? PartitionState::Creating
                                                                    : PartitionState::Destroying;
  for (std::size_t index = 0; index < reservation.partitions.size(); ++index) {
    const PartitionId partition_id = reservation.partitions[index];
    const PartitionRecord* record = state.find_partition(partition_id);
    if (record == nullptr) {
      return make_error(ErrorCode::StalePartitionGeneration,
                        "reserved partition identity is no longer known", partition_id.str());
    }
    const PartitionGeneration expected = index < reservation.partition_generations.size()
                                             ? reservation.partition_generations[index]
                                             : PartitionGeneration{};
    if (record->generation != expected) {
      return make_error(ErrorCode::StalePartitionGeneration,
                        "reserved partition generation is no longer current", partition_id.str());
    }
    if (kind != AttemptKind::CreatePartition && !destruction_safe(state, *record)) {
      return make_error(ErrorCode::DrainRequired,
                        "destructive mutation is not safe while the partition is occupied",
                        partition_id.str());
    }
    if (kind != AttemptKind::ReconfigureLayout) {
      const Status allowed = validate_transition(record->state, target);
      if (!allowed.ok()) {
        return allowed.error();
      }
    }
  }

  PartitionAttempt attempt;
  if (kind != AttemptKind::DestroyPartition) {
    // The intended result is part of the attempt: it is what a verification or
    // a later reconciliation compares the device with.
    const auto plan = state.plans.find(reservation.plan.value());
    if (plan == state.plans.end() ||
        (kind == AttemptKind::CreatePartition &&
         plan->second.planned_partitions.size() != reservation.partitions.size())) {
      return make_error(ErrorCode::StalePlan, "the plan behind this reservation is gone",
                        reservation.plan.str());
    }
    attempt.desired = plan->second.planned_partitions;
  }
  const Result<PartitionAttemptId> id = state.ids.allocate<PartitionAttemptId>();
  if (!id.ok()) {
    return id.error();
  }
  attempt.id = id.value();
  attempt.kind = kind;
  attempt.reservation = reservation.id;
  attempt.accelerator = reservation.accelerator;
  attempt.accelerator_generation = reservation.accelerator_generation;
  attempt.accelerator_boot = reservation.accelerator_boot;
  attempt.capability_generation = reservation.capability_generation;
  attempt.coordinator_epoch = reservation.coordinator_epoch;
  attempt.worker = worker.valid() ? worker : reservation.worker;
  attempt.worker_boot = worker_boot.valid() ? worker_boot : reservation.worker_boot;
  attempt.token = id.value().value();
  attempt.registered_at_ms = now_ms;
  attempt.partitions = reservation.partitions;
  attempt.state = AttemptState::Dispatched;
  attempt.dispatched_at_ms = now_ms;
  const Status validation = attempt.validate();
  if (!validation.ok()) {
    return validation.error();
  }
  if (kind != AttemptKind::ReconfigureLayout) {
    for (const PartitionId partition_id : reservation.partitions) {
      const Status moved = transition_partition(state, state.partitions.at(partition_id.value()),
                                                target,
                                                kind == AttemptKind::CreatePartition
                                                    ? "physical creation attempt registered"
                                                    : "physical destruction attempt registered");
      if (!moved.ok()) {
        return moved.error();
      }
    }
  }

  state.attempts[attempt.id.value()] = attempt;
  reservation.attempt = attempt.id;
  reservation.updated_at_ms = now_ms;
  note_layout_change(state, attempt.accelerator);
  record_event(state, ExplanationCode::AttemptRegistered, attempt.id.str(),
               std::string(to_string(kind)) + " registered before dispatch");
  bump_state_generation(state);
  return attempt;
}

namespace {

const BackendNativePartition* find_native(const BackendLayout& layout,
                                          const std::string& native_id) {
  for (const BackendNativePartition& partition : layout.partitions) {
    if (!native_id.empty() && partition.native_id == native_id) {
      return &partition;
    }
  }
  return nullptr;
}

bool native_matches(const BackendNativePartition& native, const PlannedPartition& planned) {
  if (!planned.vendor_native_profile.empty() &&
      native.vendor_native_profile != planned.vendor_native_profile) {
    return false;
  }
  return planned.resources.empty() || native.resources == planned.resources;
}

bool is_claimed(const std::vector<std::string>& claimed, const std::string& native_id) {
  return std::find(claimed.begin(), claimed.end(), native_id) != claimed.end();
}

/// Native identities that already belong to a partition on the device which is
/// not one of the excluded ones. A second logical partition must never be bound
/// to any of them.
std::vector<std::string> native_ids_in_use(const FabricState& state,
                                           const AcceleratorId& accelerator,
                                           const std::vector<PartitionId>& excluded) {
  std::vector<std::string> in_use;
  for (const auto& entry : state.partitions) {
    const PartitionRecord& record = entry.second;
    if (record.accelerator != accelerator || !occupies_device(record.state) ||
        record.native_identity.native_id.empty() ||
        std::find(excluded.begin(), excluded.end(), record.id) != excluded.end()) {
      continue;
    }
    in_use.push_back(record.native_identity.native_id);
  }
  return in_use;
}

/// Finds one observed partition of its own for every desired one: first the
/// identities the backend reports it created, in request order, then any other
/// partition of the same shape. The result is empty unless all are matched.
std::vector<const BackendNativePartition*> match_natives(
    const BackendLayout& layout, const std::vector<PlannedPartition>& desired,
    const std::vector<std::string>& created, std::vector<std::string> claimed) {
  std::vector<const BackendNativePartition*> matches;
  for (std::size_t index = 0; index < desired.size(); ++index) {
    const BackendNativePartition* match = nullptr;
    if (index < created.size()) {
      const BackendNativePartition* reported = find_native(layout, created[index]);
      if (reported != nullptr && native_matches(*reported, desired[index]) &&
          !is_claimed(claimed, reported->native_id)) {
        match = reported;
      }
    }
    for (std::size_t at = 0; match == nullptr && at < layout.partitions.size(); ++at) {
      const BackendNativePartition& candidate = layout.partitions[at];
      if (native_matches(candidate, desired[index]) && !is_claimed(claimed, candidate.native_id)) {
        match = &candidate;
      }
    }
    if (match == nullptr) {
      return {};
    }
    claimed.push_back(match->native_id);
    matches.push_back(match);
  }
  return matches;
}

void bind_native_identity(PartitionRecord& record, const BackendNativePartition& native,
                          const AcceleratorRecord& accelerator, const BackendLayout& observed) {
  record.native_identity.backend = accelerator.backend;
  record.native_identity.native_id = native.native_id;
  record.native_identity.instance_uuid = native.instance_uuid;
  record.native_identity.parent_native_id = observed.stable_key;
  record.isolation.name = native.isolation_domain;
  record.isolation.guarantees = native.isolation;
  record.isolation.backend_defined = !native.isolation_domain.empty();
}

/// A record for one observed partition that has no logical identity yet.
PartitionRecord record_for_native(const FabricState& state, const PartitionId& id,
                                  const AcceleratorRecord& accelerator,
                                  const BackendLayout& observed,
                                  const BackendNativePartition& native,
                                  const PartitionProfileId& profile_id, std::uint64_t now_ms) {
  PartitionRecord record;
  record.id = id;
  record.generation = PartitionGeneration::first();
  record.profile = profile_id;
  const PartitionProfile* profile = state.find_profile(profile_id);
  if (profile != nullptr) {
    record.profile_generation = profile->generation;
  }
  record.mechanism = accelerator.capability.mechanism;
  record.accelerator = accelerator.id;
  record.accelerator_generation = accelerator.generation;
  record.accelerator_boot = accelerator.boot_id;
  record.resources = native.resources;
  record.created_at_ms = now_ms;
  record.last_transition_at_ms = now_ms;
  bind_native_identity(record, native, accelerator, observed);
  return record;
}

/// An observation can only prove something about the device it was taken from.
Status check_observation(const FabricState& state, const AcceleratorRecord& accelerator,
                         const BackendLayout& observed) {
  const Status valid = validate_backend_layout(observed, state.limits);
  if (!valid.ok()) {
    return valid;
  }
  const auto key = state.stable_keys.find(accelerator.id.value());
  if (key != state.stable_keys.end() && key->second != observed.stable_key) {
    return failure(ErrorCode::InvalidArgument, "the observation describes another device",
                   observed.stable_key);
  }
  return success();
}

/// Replaces the whole layout of a device by the observed target layout in one
/// accounting transaction. Nothing changes when it does not close.
Status commit_reconfiguration(FabricState& state, PartitionReservation* reservation,
                              const PartitionAttempt& attempt,
                              const AcceleratorRecord& accelerator, const BackendLayout& observed,
                              const std::vector<const BackendNativePartition*>& natives,
                              const std::string& reason, std::uint64_t now_ms,
                              std::vector<PartitionId>& created,
                              std::vector<PartitionGeneration>& fenced) {
  CapacityLedger* ledger = state.find_ledger(accelerator.id);
  if (ledger == nullptr) {
    return failure(ErrorCode::CorruptState, "accelerator has no capacity ledger");
  }
  if (natives.size() != attempt.desired.size()) {
    return failure(ErrorCode::CorruptState, "observed layout does not cover the target layout");
  }
  const Status room = make_room_for_partitions(state, attempt.desired.size());
  if (!room.ok()) {
    return room;
  }
  if (state.ids.raw() > UINT64_MAX - attempt.desired.size()) {
    return failure(ErrorCode::Overflow, "identity space exhausted");
  }
  CapacityLedger working = *ledger;
  const bool held = reservation != nullptr && reservation->destructive &&
                    !reservation->resources.empty();
  if (held) {
    const Status released = working.release_reserved(reservation->resources);
    if (!released.ok()) {
      return released;
    }
  }
  for (const PartitionId partition_id : attempt.partitions) {
    const PartitionRecord* record = state.find_partition(partition_id);
    if (record == nullptr || !record->held_bucket.has_value()) {
      continue;
    }
    const Status released =
        working.move_between(*record->held_bucket, CapacityBucket::Free, record->resources);
    if (!released.ok()) {
      return released;
    }
  }
  std::vector<PartitionRecord> records;
  for (std::size_t index = 0; index < attempt.desired.size(); ++index) {
    PartitionRecord record =
        record_for_native(state, PartitionId::from_value(state.ids.raw() + index), accelerator,
                          observed, *natives[index], attempt.desired[index].profile, now_ms);
    record.state = PartitionState::Active;
    record.held_bucket = CapacityBucket::Active;
    record.last_transition_reason = reason;
    const Status taken =
        working.move_between(CapacityBucket::Free, CapacityBucket::Active, record.resources);
    if (!taken.ok()) {
      return taken;
    }
    const Status valid = record.validate();
    if (!valid.ok()) {
      return valid;
    }
    records.push_back(std::move(record));
  }
  const Status closed = working.validate();
  if (!closed.ok()) {
    return closed;
  }

  *ledger = working;
  if (held) {
    reservation->resources = ResourceVector{};
  }
  for (const PartitionId partition_id : attempt.partitions) {
    PartitionRecord* record = state.find_partition(partition_id);
    if (record == nullptr || !occupies_device(record->state)) {
      continue;
    }
    fenced.push_back(record->generation);
    supersede_partition_generation(state, *record);
    record->held_bucket.reset();
    record->state = PartitionState::Retired;
    record->last_transition_at_ms = now_ms;
    record->last_transition_reason = "superseded by a verified device reconfiguration";
    record->assignment_state = AssignmentState::Unassigned;
    record->drain = DrainProgress{};
  }
  for (auto it = state.assignments.begin(); it != state.assignments.end();) {
    const PartitionId partition = it->second.partition;
    if (std::find(attempt.partitions.begin(), attempt.partitions.end(), partition) ==
        attempt.partitions.end()) {
      ++it;
      continue;
    }
    record_event(state, ExplanationCode::ReconciledAssignmentOrphaned, it->second.id.str(),
                 "assignment removed because its partition generation was superseded");
    it = state.assignments.erase(it);
  }
  for (PartitionRecord& record : records) {
    (void)state.ids.allocate<PartitionId>();
    stamp_partition_evidence(state, record, accelerator, now_ms, observed.evidence.provenance,
                             observed.evidence.source);
    created.push_back(record.id);
    state.partitions[record.id.value()] = record;
  }
  return success();
}

}  // namespace


MutationOutcome apply_mutation_result_locked(FabricState& state,
                                             const PartitionAttemptId& attempt_id,
                                             const Result<BackendMutationResult>& mutation,
                                             const BackendLayout* observed, std::uint64_t now_ms) {
  MutationOutcome outcome;
  outcome.attempt = attempt_id;
  PartitionAttempt* attempt = state.find_attempt(attempt_id);
  if (attempt == nullptr) {
    outcome.message = "attempt is not known";
    outcome.explanation.add(ExplanationCode::CommitRejected, attempt_id.str(),
                            "attempt is not known");
    return outcome;
  }
  outcome.reservation = attempt->reservation;
  outcome.accelerator = attempt->accelerator;
  outcome.partitions = attempt->partitions;

  PartitionReservation* reservation = state.find_reservation(attempt->reservation);
  if (reservation == nullptr) {
    outcome.message = "reservation is not known";
    outcome.explanation.add(ExplanationCode::CommitRejected, attempt->reservation.str(),
                            "reservation is not known");
    return outcome;
  }
  outcome.plan = reservation->plan;
  if (attempt_settled(attempt->state)) {
    outcome.state = attempt->state;
    outcome.committed = attempt->state == AttemptState::Succeeded;
    outcome.message = "attempt already settled: " + attempt->detail;
    outcome.explanation.add(ExplanationCode::CommitRejected, attempt_id.str(), outcome.message);
    return outcome;
  }
  if (attempt->state == AttemptState::OutcomeUnknown) {
    outcome.state = AttemptState::OutcomeUnknown;
    outcome.outcome_unknown = true;
    outcome.reconciliation_required = true;
    outcome.message = "attempt outcome is unknown and requires reconciliation";
    outcome.explanation.add(ExplanationCode::OutcomeUnknown, attempt_id.str(), attempt->detail);
    return outcome;
  }
  note_layout_change(state, attempt->accelerator);

  bool accepted = false;
  bool ambiguous = false;
  std::vector<std::string> created_native_ids;
  std::string detail;
  if (mutation.ok()) {
    accepted = mutation.value().accepted;
    ambiguous = mutation.value().ambiguous;
    created_native_ids = mutation.value().created_native_ids;
    detail = mutation.value().detail;
  } else {
    // A backend call that failed after dispatch may still have applied the
    // change: the runtime never assumes otherwise.
    ambiguous = true;
    detail = to_string(mutation.error());
  }

  AcceleratorRecord* accelerator = state.find_accelerator(attempt->accelerator);
  if (accelerator == nullptr) {
    attempt->state = AttemptState::Failed;
    attempt->settled_at_ms = now_ms;
    attempt->detail = "accelerator disappeared before the result could be applied";
    outcome.state = AttemptState::Failed;
    outcome.message = attempt->detail;
    outcome.explanation.add(ExplanationCode::PhysicalVerificationFailed, attempt_id.str(),
                            attempt->detail);
    return outcome;
  }

  // The authority the attempt was dispatched under must still be the current
  // one. A change that was applied under lost authority is left to
  // reconciliation instead of being published.
  std::string authority_lost;
  if (reservation_is_terminal(reservation->lifecycle)) {
    authority_lost = std::string("the reservation is ") + to_string(reservation->lifecycle);
  } else if (attempt->coordinator_epoch != state.coordinator_epoch) {
    authority_lost = "the coordinator epoch advanced";
  } else if (attempt->accelerator_generation != accelerator->generation ||
             attempt->accelerator_boot != accelerator->boot_id) {
    authority_lost = "the device generation changed";
  }

  bool verified = false;
  std::string verification_detail;
  std::vector<const BackendNativePartition*> natives;
  if (!accepted) {
    verification_detail = std::string("backend rejected the ") +
                          (attempt->kind == AttemptKind::ReconfigureLayout  ? "reconfiguration"
                           : attempt->kind == AttemptKind::DestroyPartition ? "destruction"
                                                                            : "mutation");
  } else if (!authority_lost.empty()) {
    verification_detail = "the result cannot be published because " + authority_lost;
  } else if (observed == nullptr) {
    verification_detail = "no fresh physical observation is available to verify the result";
  } else if (!observed->device_present) {
    verification_detail = "device is no longer present after the mutation";
  } else if (const Status usable = check_observation(state, *accelerator, *observed);
             !usable.ok()) {
    verification_detail = "the observation is not usable: " + to_string(usable.error());
  } else if (observed->boot_id.valid() && accelerator->boot_id.valid() &&
             observed->boot_id != accelerator->boot_id) {
    verification_detail = "the observation comes from another device incarnation";
  } else if (attempt->kind == AttemptKind::DestroyPartition) {
    verified = std::none_of(
        attempt->partitions.begin(), attempt->partitions.end(), [&](const PartitionId id) {
          const PartitionRecord* record = state.find_partition(id);
          return record != nullptr &&
                 find_native(*observed, record->native_identity.native_id) != nullptr;
        });
    verification_detail = verified ? "no destroyed partition remains in observed state"
                                   : "a destroyed partition still exists in observed state";
  } else if (attempt->kind == AttemptKind::ReconfigureLayout) {
    if (observed->partitions.size() == attempt->desired.size()) {
      natives = match_natives(*observed, attempt->desired, created_native_ids, {});
    }
    verified = !natives.empty();
    verification_detail = verified ? "observed layout matches the planned geometry"
                                   : "observed layout does not match the planned geometry";
  } else {
    const bool ids_present =
        std::all_of(created_native_ids.begin(), created_native_ids.end(),
                    [observed](const std::string& id) { return find_native(*observed, id) != nullptr; });
    if (ids_present && attempt->desired.size() == attempt->partitions.size()) {
      natives = match_natives(*observed, attempt->desired, created_native_ids,
                              native_ids_in_use(state, attempt->accelerator, attempt->partitions));
    }
    verified = !natives.empty();
    verification_detail = verified
                              ? "every requested partition exists in freshly observed state"
                              : "observed layout does not contain the requested partitions";
  }
  if (accepted && !verified) {
    ambiguous = true;
  }

  if (verified) {
    // Every partition has to be able to reach its final state before the first
    // one is changed; otherwise the result is left to reconciliation.
    Status committed = success();
    if (attempt->kind == AttemptKind::ReconfigureLayout) {
      std::vector<PartitionId> created;
      std::vector<PartitionGeneration> fenced;
      committed = commit_reconfiguration(state, reservation, *attempt, *accelerator, *observed,
                                         natives, "created by a verified device reconfiguration",
                                         now_ms, created, fenced);
      if (committed.ok()) {
        // The outcome reports the partitions this mutation produced, not the
        // set it replaced.
        outcome.partitions = created;
        for (const PartitionGeneration generation : fenced) {
          outcome.explanation.add(ExplanationCode::StalePartitionGenerationRejected,
                                  attempt->id.str(),
                                  "fenced superseded partition generation " +
                                      std::to_string(generation.value()));
        }
      }
    } else {
      const PartitionState target = attempt->kind == AttemptKind::CreatePartition
                                        ? PartitionState::Active
                                        : PartitionState::Retired;
      for (const PartitionId partition_id : attempt->partitions) {
        const PartitionRecord* record = state.find_partition(partition_id);
        if (record == nullptr) {
          committed = failure(ErrorCode::StalePartitionGeneration,
                              "partition identity is no longer known", partition_id.str());
        } else {
          committed = validate_transition(record->state, target);
        }
        if (!committed.ok()) {
          break;
        }
      }
      for (std::size_t index = 0; committed.ok() && index < attempt->partitions.size(); ++index) {
        PartitionRecord& record = state.partitions.at(attempt->partitions[index].value());
        if (target == PartitionState::Active) {
          bind_native_identity(record, *natives[index], *accelerator, *observed);
          stamp_partition_evidence(state, record, *accelerator, now_ms,
                                   observed->evidence.provenance, observed->evidence.source);
          record.externally_observed = false;
          committed = transition_partition(state, record, target, "physical creation verified");
        } else {
          const bool already_retired = record.state == target;
          committed = transition_partition(state, record, target, "physical destruction verified");
          if (committed.ok() && !already_retired) {
            supersede_partition_generation(state, record);
          }
        }
      }
    }
    if (committed.ok()) {
      for (const PartitionId partition_id : outcome.partitions) {
        const PartitionRecord* record = state.find_partition(partition_id);
        outcome.generations.push_back(record != nullptr ? record->generation
                                                        : PartitionGeneration{});
      }
      attempt->state = AttemptState::Succeeded;
      attempt->settled_at_ms = now_ms;
      attempt->detail = verification_detail;
      reservation->lifecycle = ReservationLifecycle::Committed;
      reservation->updated_at_ms = now_ms;
      outcome.state = AttemptState::Succeeded;
      outcome.committed = true;
      outcome.verified_physically = true;
      const bool reconfigured = attempt->kind == AttemptKind::ReconfigureLayout;
      outcome.message = reconfigured ? "device reconfiguration verified and committed"
                                     : "mutation verified against freshly observed physical state";
      outcome.explanation.add(reconfigured ? ExplanationCode::ReconfigurationVerified
                                           : ExplanationCode::PhysicalVerificationPassed,
                              attempt->id.str(), verification_detail);
      bump_state_generation(state);
      record_event(state,
                   reconfigured ? ExplanationCode::ReconfigurationExecuted
                                : ExplanationCode::CommitAccepted,
                   attempt->id.str(), outcome.message);
      return outcome;
    }
    ambiguous = true;
    verification_detail = "the verified result could not be committed: " +
                          to_string(committed.error());
  }

  if (ambiguous) {
    lose_attempt_locked(state, *attempt, verification_detail + " (" + detail + ")", now_ms);
    outcome.state = AttemptState::OutcomeUnknown;
    outcome.outcome_unknown = true;
    outcome.reconciliation_required = true;
    outcome.message = "physical outcome is unknown; the runtime will not replay a destructive or "
                      "non-idempotent mutation without reconciliation";
    outcome.explanation.add(ExplanationCode::OutcomeUnknown, attempt->id.str(), attempt->detail);
    bump_state_generation(state);
    return outcome;
  }

  // The backend positively determined that nothing was applied.
  attempt->state = AttemptState::Failed;
  attempt->settled_at_ms = now_ms;
  attempt->detail = verification_detail + " (" + detail + ")";
  if (attempt->kind == AttemptKind::CreatePartition) {
    // A reservation that is still current can be retried under the same
    // authority; one that was fenced meanwhile gives its capacity back.
    const bool current = !reservation_is_terminal(reservation->lifecycle);
    for (const PartitionId partition_id : attempt->partitions) {
      PartitionRecord* record = state.find_partition(partition_id);
      if (record == nullptr || !occupies_device(record->state)) {
        continue;
      }
      const Status moved =
          transition_partition(state, *record,
                               current ? PartitionState::Reserved : PartitionState::Retired,
                               "mutation failed without effect");
      if (!moved.ok()) {
        record_event(state, ExplanationCode::CommitRejected, record->id.str(),
                     to_string(moved.error()));
      } else if (!current) {
        supersede_partition_generation(state, *record);
      }
    }
  } else {
    if (!reservation_is_terminal(reservation->lifecycle)) {
      reservation->lifecycle = ReservationLifecycle::Failed;
      reservation->reason = attempt->detail;
    }
    const Status released = return_reservation_capacity(state, *reservation, attempt->detail, now_ms);
    if (!released.ok()) {
      record_event(state, ExplanationCode::AccountingViolation, reservation->id.str(),
                   to_string(released.error()));
    }
    for (const PartitionId partition_id : attempt->partitions) {
      PartitionRecord* record = state.find_partition(partition_id);
      if (attempt->kind == AttemptKind::DestroyPartition && record != nullptr) {
        (void)transition_partition(state, *record, PartitionState::RevalidationRequired,
                                   "destruction did not take effect");
      }
    }
  }
  reservation->updated_at_ms = now_ms;
  outcome.state = AttemptState::Failed;
  outcome.message = attempt->detail;
  outcome.explanation.add(ExplanationCode::PhysicalVerificationFailed, attempt->id.str(),
                          attempt->detail);
  bump_state_generation(state);
  record_event(state, ExplanationCode::CommitRejected, attempt->id.str(), attempt->detail);
  return outcome;
}

// ---------------------------------------------------------------------------
// Reservation
// ---------------------------------------------------------------------------

namespace {

Result<PartitionReservation> reserve_locked(FabricState& state, const PartitionPlanId& plan_id,
                                            const WorkerId& worker, const WorkerBootId& worker_boot,
                                            std::uint64_t now) {
  const Status status = check_open(state);
  if (!status.ok()) {
    return status.error();
  }
  auto plan_it = state.plans.find(plan_id.value());
  if (plan_it == state.plans.end()) {
    return make_error(ErrorCode::StalePlan, "plan is not known", plan_id.str());
  }
  PartitionPlan& plan = plan_it->second;
  if (!plan.feasible()) {
    return make_error(ErrorCode::PolicyRejected, "plan is not feasible and cannot be reserved",
                      to_string(plan.outcome));
  }
  expire_reservations_locked(state, now);
  const Status binding = validate_plan_binding(state, plan, now, state.policy.require_fresh_evidence);
  if (!binding.ok()) {
    plan.terminal = true;
    plan.explanation.add(ExplanationCode::StalePlanRejected, plan_id.str(),
                         to_string(binding.error()));
    record_event(state, ExplanationCode::StalePlanRejected, plan_id.str(),
                 to_string(binding.error()));
    return binding.error();
  }
  if (plan.outcome == PlanOutcome::FeasibleAfterReconfiguration) {
    return make_error(ErrorCode::ReconfigurationRequired,
                      "a destructive reconfiguration plan is committed by execute_reconfiguration",
                      plan_id.str());
  }
  Status room = make_room_for_reservation(state);
  if (room.ok()) {
    room = check_accelerator_partition_bound(state, plan.binding.accelerator,
                                             plan.planned_partitions.size());
  }
  if (room.ok()) {
    room = make_room_for_partitions(state, plan.planned_partitions.size());
  }
  if (!room.ok()) {
    return room.error();
  }

  ResourceVector needed;
  for (const PlannedPartition& planned : plan.planned_partitions) {
    if (needed.empty()) {
      needed = planned.resources;
      continue;
    }
    const Status accumulated = needed.add_assign(planned.resources);
    if (!accumulated.ok()) {
      return accumulated.error();
    }
  }
  CapacityLedger& ledger = state.ledgers[plan.binding.accelerator.value()];
  const Status reserved = ledger.reserve(needed);
  if (!reserved.ok()) {
    plan.explanation.add(ExplanationCode::ReserveRejected, plan_id.str(),
                         to_string(reserved.error()));
    record_event(state, ExplanationCode::ReserveRejected, plan_id.str(),
                 to_string(reserved.error()));
    return reserved.error();
  }

  const Result<PartitionReservationId> reservation_id =
      state.ids.allocate<PartitionReservationId>();
  if (!reservation_id.ok()) {
    (void)ledger.release_reserved(needed);
    return reservation_id.error();
  }
  PartitionReservation reservation;
  reservation.id = reservation_id.value();
  reservation.plan = plan.id;
  reservation.plan_generation = plan.generation;
  reservation.accelerator = plan.binding.accelerator;
  reservation.accelerator_generation = plan.binding.accelerator_generation;
  reservation.accelerator_boot = plan.binding.accelerator_boot;
  reservation.capability_generation = plan.binding.capability_generation;
  reservation.topology_generation = plan.binding.topology_generation;
  reservation.policy_generation = state.policy_generation;
  reservation.coordinator_epoch = state.coordinator_epoch;
  reservation.worker = worker;
  reservation.worker_boot = worker_boot;
  reservation.lifecycle = ReservationLifecycle::Active;
  reservation.resources = needed;
  reservation.destructive = false;
  reservation.created_at_ms = now;
  reservation.updated_at_ms = now;
  reservation.expires_at_ms = plan.binding.valid_until_ms;
  reservation.planned_mutations = static_cast<std::uint32_t>(plan.planned_partitions.size());

  bool failed = false;
  Status failure_status = success();
  for (const PlannedPartition& planned : plan.planned_partitions) {
    const Result<PartitionId> partition_id = state.ids.allocate<PartitionId>();
    if (!partition_id.ok()) {
      failed = true;
      failure_status = partition_id.error();
      break;
    }
    const PartitionProfile* profile = state.find_profile(planned.profile);
    PartitionRecord record;
    record.id = partition_id.value();
    record.generation = PartitionGeneration::first();
    record.profile = planned.profile;
    record.profile_generation = planned.profile_generation;
    record.mechanism = profile != nullptr ? profile->mechanism : PartitionMechanism::None;
    record.accelerator = plan.binding.accelerator;
    record.accelerator_generation = plan.binding.accelerator_generation;
    record.accelerator_boot = plan.binding.accelerator_boot;
    record.resources = planned.resources;
    record.state = PartitionState::Reserved;
    record.held_bucket = CapacityBucket::Reserved;
    record.provenance = state.accelerators[plan.binding.accelerator.value()].provenance;
    record.created_at_ms = now;
    record.last_transition_at_ms = now;
    record.last_transition_reason = "capacity reserved against plan " + plan.id.str();
    const Status validation = record.validate();
    if (!validation.ok()) {
      failed = true;
      failure_status = validation;
      break;
    }
    state.partitions[record.id.value()] = record;
    reservation.partitions.push_back(record.id);
    reservation.partition_generations.push_back(record.generation);
  }
  if (!failed) {
    failure_status = reservation.validate();
    failed = !failure_status.ok();
  }
  if (failed) {
    for (const PartitionId partition_id : reservation.partitions) {
      state.partitions.erase(partition_id.value());
    }
    (void)ledger.release_reserved(needed);
    return failure_status.error();
  }

  state.reservations[reservation.id.value()] = reservation;
  // The reservation is part of the plan's own transition: rebind the plan to
  // the layout it now owns, so that later validation detects only changes this
  // plan did not cause. The plan itself is consumed: one plan authorises one
  // reservation.
  for (std::size_t index = 0; index < reservation.partitions.size(); ++index) {
    plan.binding.layout.emplace_back(reservation.partitions[index],
                                     reservation.partition_generations[index]);
  }
  plan.terminal = true;
  bump_state_generation(state);
  record_event(state, ExplanationCode::ReserveAccepted, reservation.id.str(),
               "reserved " + needed.format());
  return reservation;
}

}  // namespace

Result<PartitionReservation> PartitionFabric::reserve(const PartitionPlanId& plan_id) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  return reserve_locked(impl_->state, plan_id, WorkerId{}, WorkerBootId{}, impl_->now());
}

Result<PartitionReservation> PartitionFabric::reserve_for_worker(const PartitionPlanId& plan_id,
                                                                 const WorkerId& worker,
                                                                 const WorkerBootId& worker_boot,
                                                                 const CoordinatorEpoch& epoch) {
  // The authority check and the reservation are one step: a worker incarnation
  // that is fenced in between would keep a reservation nobody ends.
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const auto it = state.workers.find(worker.value());
  if (it == state.workers.end()) {
    return make_error(ErrorCode::StaleWorker,
                      "reservation cannot be bound to an unregistered worker", worker.str());
  }
  if (it->second.boot != worker_boot) {
    return make_error(ErrorCode::StaleWorker,
                      "reservation cannot be bound to a superseded worker incarnation",
                      worker_boot.hex());
  }
  if (it->second.fenced) {
    return make_error(ErrorCode::Fenced,
                      "reservation cannot be bound to a fenced worker incarnation",
                      worker_boot.hex());
  }
  if (epoch != state.coordinator_epoch) {
    return make_error(ErrorCode::StaleCoordinatorEpoch,
                      "reservation cannot be bound under a superseded coordinator epoch");
  }
  return reserve_locked(state, plan_id, worker, worker_boot, impl_->now());
}

Status PartitionFabric::release_reservation(const PartitionReservationId& reservation_id,
                                            std::string reason) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  PartitionReservation* reservation = state.find_reservation(reservation_id);
  if (reservation == nullptr) {
    return failure(ErrorCode::NotFound, "reservation is not known", reservation_id.str());
  }
  return release_reservation_locked(state, *reservation, std::move(reason), impl_->now());
}

Status PartitionFabric::fence_reservation(const PartitionReservationId& reservation_id,
                                          std::string reason) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  PartitionReservation* reservation = state.find_reservation(reservation_id);
  if (reservation == nullptr) {
    return failure(ErrorCode::NotFound, "reservation is not known", reservation_id.str());
  }
  if (!reservation_is_terminal(reservation->lifecycle) &&
      reservation_in_flight(state, *reservation)) {
    return failure(ErrorCode::ReconciliationRequired,
                   "reservation cannot be fenced while a physical attempt is in flight",
                   reservation_id.str());
  }
  return fence_reservation_locked(state, *reservation, std::move(reason), impl_->now());
}

// ---------------------------------------------------------------------------
// Execute
// ---------------------------------------------------------------------------

Result<MutationOutcome> PartitionFabric::execute(const PartitionReservationId& reservation_id,
                                                 AcceleratorBackend* backend) {
  AcceleratorBackend* target = backend != nullptr ? backend : impl_->local_backend.get();
  if (target == nullptr) {
    return make_error(ErrorCode::InvalidArgument,
                      "no backend is available to execute the physical mutation");
  }

  std::unique_lock<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  Status status = check_open(state);
  if (!status.ok()) {
    return status.error();
  }
  PartitionReservation* reservation = state.find_reservation(reservation_id);
  if (reservation == nullptr) {
    return make_error(ErrorCode::NotFound, "reservation is not known", reservation_id.str());
  }
  if (reservation->lifecycle != ReservationLifecycle::Active) {
    return make_error(ErrorCode::StaleReservation, "reservation is not active",
                      std::string(reservation_id.str()) + " is " +
                          to_string(reservation->lifecycle));
  }
  if (impl_->require_worker_for_mutation && !reservation->worker.valid()) {
    return make_error(ErrorCode::StaleWorker,
                      "this deployment requires a worker incarnation to own physical mutation",
                      reservation_id.str());
  }
  if (reservation->destructive) {
    return make_error(ErrorCode::InvalidRequest,
                      "a destructive reservation is not executed as a creation",
                      reservation_id.str());
  }
  if (reservation_attempt_unsettled(state, *reservation)) {
    return make_error(ErrorCode::StaleReservation,
                      "the reservation already has an attempt in flight", reservation_id.str());
  }
  const std::uint64_t now = impl_->now();
  status = revalidate_reservation_locked(state, *reservation, now);
  if (!status.ok()) {
    return status.error();
  }

  const Result<PartitionAttempt> registered =
      register_attempt_locked(state, *reservation, AttemptKind::CreatePartition, WorkerId{},
                              WorkerBootId{}, now);
  if (!registered.ok()) {
    return registered.error();
  }
  const PartitionAttempt attempt = registered.value();
  const AcceleratorRecord& accelerator = state.accelerators.at(attempt.accelerator.value());

  PartitionMutationRequest request;
  request.stable_key = state.stable_keys[accelerator.id.value()];
  request.expected_boot = accelerator.boot_id;
  request.expected_accelerator_generation = accelerator.generation;
  request.expected_capability_generation = accelerator.capability.generation;
  request.coordinator_epoch = state.coordinator_epoch;
  request.worker = attempt.worker;
  request.worker_boot = attempt.worker_boot;
  request.attempt = attempt.id;
  request.idempotency_token = attempt.token;
  request.destructive = false;
  request.full_device_reconfiguration = false;
  for (std::size_t index = 0; index < attempt.partitions.size(); ++index) {
    NativePartitionSpec spec;
    spec.vendor_native_profile = attempt.desired[index].vendor_native_profile;
    spec.profile = attempt.desired[index].profile;
    spec.resources = attempt.desired[index].resources;
    spec.logical_partition = attempt.partitions[index];
    request.desired.push_back(std::move(spec));
  }
  const std::string stable_key = request.stable_key;
  lock.unlock();

  Result<BackendMutationResult> mutation = target->create_partitions(request);
  BackendLayout observed;
  bool have_observed = false;
  if (mutation.ok() && mutation.value().accepted) {
    Result<BackendLayout> layout = target->query_layout(stable_key);
    if (layout.ok()) {
      observed = layout.value();
      have_observed = true;
    }
  }

  lock.lock();
  const std::uint64_t settled_at = impl_->now();
  return apply_mutation_result_locked(state, attempt.id, mutation,
                                      have_observed ? &observed : nullptr, settled_at);
}

Result<MutationOutcome> PartitionFabric::apply_mutation_result(
    const PartitionAttemptId& attempt_id, const BackendMutationResult& result,
    const BackendLayout* observed) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const Result<BackendMutationResult> mutation = result;
  return apply_mutation_result_locked(state, attempt_id, mutation, observed, impl_->now());
}

Status PartitionFabric::mark_attempt_outcome_unknown(const PartitionAttemptId& attempt_id,
                                                     std::string reason) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  PartitionAttempt* attempt = state.find_attempt(attempt_id);
  if (attempt == nullptr) {
    return failure(ErrorCode::NotFound, "attempt is not known", attempt_id.str());
  }
  if (!attempt_in_flight(*attempt)) {
    return success();
  }
  lose_attempt_locked(state, *attempt, reason.empty() ? "acknowledgement was lost" : reason,
                      impl_->now());
  bump_state_generation(state);
  return success();
}

Result<PartitionAttempt> PartitionFabric::register_attempt(
    const PartitionReservationId& reservation_id, AttemptKind kind, const WorkerId& worker,
    const WorkerBootId& worker_boot) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const Status open = check_open(state);
  if (!open.ok()) {
    return open.error();
  }
  PartitionReservation* reservation = state.find_reservation(reservation_id);
  if (reservation == nullptr) {
    return make_error(ErrorCode::NotFound, "reservation is not known", reservation_id.str());
  }
  if (reservation->lifecycle != ReservationLifecycle::Active) {
    return make_error(ErrorCode::StaleReservation, "reservation is not active",
                      to_string(reservation->lifecycle));
  }
  const std::uint64_t now = impl_->now();
  if (!reservation_attempt_unsettled(state, *reservation)) {
    // A delegated mutation passes the same checks as a local one.
    const Status current = revalidate_reservation_locked(state, *reservation, now);
    if (!current.ok()) {
      return current.error();
    }
  }
  return register_attempt_locked(state, *reservation, kind, worker, worker_boot, now);
}

// ---------------------------------------------------------------------------
// Destruction and destructive reconfiguration
// ---------------------------------------------------------------------------

namespace {

/// Allocates the plan and reservation records that give a destruction or a
/// destructive reconfiguration an explicit authority envelope.
Result<PartitionReservation> create_destructive_reservation_locked(
    FabricState& state, const AcceleratorRecord& accelerator,
    const std::vector<PartitionRecord*>& affected, const ResourceVector& hold, bool device_wide,
    std::uint64_t now_ms) {
  const Status plan_room = make_room_for_plan(state, now_ms);
  if (!plan_room.ok()) {
    return plan_room.error();
  }
  const Status reservation_room = make_room_for_reservation(state);
  if (!reservation_room.ok()) {
    return reservation_room.error();
  }
  CapacityLedger* ledger = state.find_ledger(accelerator.id);
  if (ledger == nullptr) {
    return make_error(ErrorCode::CorruptState, "accelerator has no capacity ledger");
  }
  const Result<PartitionPlanId> plan_id = state.ids.allocate<PartitionPlanId>();
  if (!plan_id.ok()) {
    return plan_id.error();
  }
  const Result<PartitionReservationId> reservation_id =
      state.ids.allocate<PartitionReservationId>();
  if (!reservation_id.ok()) {
    return reservation_id.error();
  }
  PartitionPlan plan;
  plan.id = plan_id.value();
  plan.generation = PartitionPlanGeneration::first();
  plan.outcome = PlanOutcome::FeasibleAfterReconfiguration;
  // This plan exists only as the envelope of the reservation below.
  plan.terminal = true;
  plan.created_at_ms = now_ms;
  plan.binding.accelerator = accelerator.id;
  plan.binding.accelerator_generation = accelerator.generation;
  plan.binding.accelerator_boot = accelerator.boot_id;
  plan.binding.capability_generation = accelerator.capability.generation;
  plan.binding.topology_generation = accelerator.topology_generation;
  plan.binding.policy_generation = state.policy_generation;
  plan.binding.coordinator_epoch = state.coordinator_epoch;
  plan.binding.state_generation = state.state_generation;
  plan.binding.evidence_generation = accelerator.evidence.generation;
  plan.binding.planned_at_ms = now_ms;
  plan.binding.valid_until_ms =
      state.policy.max_evidence_age_ms == 0 ? 0 : now_ms + state.policy.max_evidence_age_ms;
  for (const PartitionRecord* record : affected) {
    plan.binding.layout.emplace_back(record->id, record->generation);
    PlannedPartition planned;
    planned.profile = record->profile;
    planned.profile_generation = record->profile_generation;
    planned.resources = record->resources;
    planned.ordinal = static_cast<std::uint32_t>(plan.binding.layout.size());
    const PartitionProfile* profile = state.find_profile(record->profile);
    planned.vendor_native_profile = profile != nullptr ? profile->vendor_native : std::string{};
    plan.planned_partitions.push_back(std::move(planned));
  }
  plan.explanation.add(ExplanationCode::ReconfigurationPlanned, accelerator.id.str(),
                       device_wide ? "device-wide destructive reconfiguration"
                                   : "destruction of a single partition");
  plan.explanation.set_summary(device_wide ? "destructive device reconfiguration"
                                           : "partition destruction");
  plan.explanation.canonicalize(state.limits.max_explanations);

  PartitionReservation reservation;
  reservation.id = reservation_id.value();
  reservation.plan = plan.id;
  reservation.plan_generation = plan.generation;
  reservation.accelerator = accelerator.id;
  reservation.accelerator_generation = accelerator.generation;
  reservation.accelerator_boot = accelerator.boot_id;
  reservation.capability_generation = accelerator.capability.generation;
  reservation.topology_generation = accelerator.topology_generation;
  reservation.policy_generation = state.policy_generation;
  reservation.coordinator_epoch = state.coordinator_epoch;
  reservation.lifecycle = ReservationLifecycle::Active;
  reservation.destructive = true;
  reservation.created_at_ms = now_ms;
  reservation.updated_at_ms = now_ms;
  reservation.expires_at_ms = plan.binding.valid_until_ms;
  for (const PartitionRecord* record : affected) {
    reservation.partitions.push_back(record->id);
    reservation.partition_generations.push_back(record->generation);
  }
  if (!hold.empty()) {
    const Status reserved = ledger->reserve(hold);
    if (!reserved.ok()) {
      return reserved.error();
    }
    reservation.resources = hold;
  }
  state.plans[plan.id.value()] = plan;
  state.reservations[reservation.id.value()] = reservation;
  bump_state_generation(state);
  return reservation;
}

/// The checks a destruction needs before it may be registered.
Status check_destructible(FabricState& state, const PartitionId& partition_id,
                          PartitionRecord*& record, AcceleratorRecord*& accelerator) {
  record = state.find_partition(partition_id);
  if (record == nullptr) {
    return failure(ErrorCode::NotFound, "partition is not known", partition_id.str());
  }
  if (is_terminal_state(record->state)) {
    return failure(ErrorCode::StalePartitionGeneration,
                   "partition generation is already retired",
                   std::string(partition_id.str()) + " is " + to_string(record->state));
  }
  if (record->native_identity.native_id.empty()) {
    return failure(ErrorCode::RevalidationRequired,
                   "partition has no verified physical identity to destroy", partition_id.str());
  }
  if (!destruction_safe(state, *record)) {
    return failure(ErrorCode::DrainRequired,
                   "destructive mutation is not safe while the partition is occupied",
                   partition_id.str());
  }
  const Status allowed = validate_transition(record->state, PartitionState::Destroying);
  if (!allowed.ok()) {
    return allowed;
  }
  accelerator = state.find_accelerator(record->accelerator);
  if (accelerator == nullptr) {
    return failure(ErrorCode::NotFound, "partition accelerator is not registered");
  }
  if (accelerator->generation != record->accelerator_generation) {
    (void)transition_partition(state, *record, PartitionState::RevalidationRequired,
                               "device generation changed before destruction");
    return failure(ErrorCode::StaleGeneration,
                   "device generation changed before destruction was dispatched");
  }
  return success();
}

}  // namespace

Result<MutationOutcome> PartitionFabric::destroy_partition(const PartitionId& partition_id,
                                                           AcceleratorBackend* backend) {
  AcceleratorBackend* target = backend != nullptr ? backend : impl_->local_backend.get();
  if (target == nullptr) {
    return make_error(ErrorCode::InvalidArgument,
                      "no backend is available to execute the physical mutation");
  }
  std::unique_lock<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  Status status = check_open(state);
  if (!status.ok()) {
    return status.error();
  }
  PartitionRecord* record = nullptr;
  AcceleratorRecord* accelerator = nullptr;
  status = check_destructible(state, partition_id, record, accelerator);
  if (!status.ok()) {
    return status.error();
  }
  const std::uint64_t now = impl_->now();
  const Result<PartitionReservation> reservation = create_destructive_reservation_locked(
      state, *accelerator, {record}, ResourceVector{}, false, now);
  if (!reservation.ok()) {
    return reservation.error();
  }
  PartitionReservation& stored = state.reservations.at(reservation.value().id.value());
  status = revalidate_reservation_locked(state, stored, now);
  if (!status.ok()) {
    return status.error();
  }
  const Result<PartitionAttempt> registered =
      register_attempt_locked(state, stored, AttemptKind::DestroyPartition, WorkerId{},
                              WorkerBootId{}, now);
  if (!registered.ok()) {
    (void)fence_reservation_locked(state, stored, to_string(registered.error()), now);
    return registered.error();
  }
  const PartitionAttempt attempt = registered.value();
  const std::string stable_key = state.stable_keys[accelerator->id.value()];
  const std::string native_id = record->native_identity.native_id;

  PartitionMutationRequest request;
  request.stable_key = stable_key;
  request.expected_boot = accelerator->boot_id;
  request.expected_accelerator_generation = accelerator->generation;
  request.expected_capability_generation = accelerator->capability.generation;
  request.coordinator_epoch = state.coordinator_epoch;
  request.worker = attempt.worker;
  request.worker_boot = attempt.worker_boot;
  request.attempt = attempt.id;
  request.idempotency_token = attempt.token;
  request.destructive = true;
  request.full_device_reconfiguration = false;
  request.remove_native_ids.push_back(native_id);
  lock.unlock();

  Result<BackendMutationResult> mutation = target->destroy_partitions(request);
  BackendLayout observed;
  bool have_observed = false;
  if (mutation.ok() && mutation.value().accepted) {
    Result<BackendLayout> layout = target->query_layout(stable_key);
    if (layout.ok()) {
      observed = layout.value();
      have_observed = true;
    }
  }

  lock.lock();
  return apply_mutation_result_locked(state, attempt.id, mutation,
                                      have_observed ? &observed : nullptr, impl_->now());
}

Result<MutationOutcome> PartitionFabric::execute_reconfiguration(const PartitionPlanId& plan_id,
                                                                 AcceleratorBackend* backend) {
  AcceleratorBackend* target = backend != nullptr ? backend : impl_->local_backend.get();
  if (target == nullptr) {
    return make_error(ErrorCode::InvalidArgument,
                      "no backend is available to execute the physical mutation");
  }
  std::unique_lock<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  Status status = check_open(state);
  if (!status.ok()) {
    return status.error();
  }
  const auto plan_it = state.plans.find(plan_id.value());
  if (plan_it == state.plans.end()) {
    return make_error(ErrorCode::StalePlan, "plan is not known", plan_id.str());
  }
  // A copy: making room for the envelope below may drop spent plans.
  const PartitionPlan plan = plan_it->second;
  if (plan.outcome != PlanOutcome::FeasibleAfterReconfiguration) {
    return make_error(ErrorCode::InvalidRequest,
                      "plan is not a destructive reconfiguration plan", to_string(plan.outcome));
  }
  const std::uint64_t now = impl_->now();
  // A stale destructive plan is never executed.
  status = validate_plan_binding(state, plan, now, state.policy.require_fresh_evidence);
  if (!status.ok()) {
    plan_it->second.terminal = true;
    record_event(state, ExplanationCode::ReconfigurationStale, plan_id.str(),
                 to_string(status.error()));
    return status.error();
  }
  AcceleratorRecord* accelerator = state.find_accelerator(plan.binding.accelerator);
  if (accelerator == nullptr) {
    return make_error(ErrorCode::NotFound, "planned accelerator is no longer registered");
  }
  if (!state.policy.allow_destructive_reconfiguration ||
      !plan.request.allow_destructive_reconfiguration) {
    return make_error(ErrorCode::PolicyRejected,
                      "destructive reconfiguration is not permitted by policy");
  }
  if (device_has_attempt_in_flight(state, accelerator->id)) {
    return make_error(ErrorCode::Busy, "another physical attempt is in flight on this device",
                      accelerator->id.str());
  }

  std::vector<PartitionRecord*> affected;
  for (auto& entry : state.partitions) {
    PartitionRecord& record = entry.second;
    if (record.accelerator != accelerator->id || !occupies_device(record.state)) {
      continue;
    }
    if (!destruction_safe(state, record)) {
      return make_error(ErrorCode::DrainRequired,
                        "destructive reconfiguration is not safe while a partition is occupied",
                        record.id.str());
    }
    const Status allowed =
        validate_transition(record.state, PartitionState::ReconfigurationRequired);
    if (!allowed.ok()) {
      return make_error(ErrorCode::ReservationConflict,
                        "a partition on this device cannot be replaced in its present state",
                        record.id.str() + " is " + to_string(record.state));
    }
    affected.push_back(&record);
  }

  ResourceVector target_capacity;
  for (const PlannedPartition& planned : plan.planned_partitions) {
    if (target_capacity.empty()) {
      target_capacity = planned.resources;
      continue;
    }
    const Status accumulated = target_capacity.add_assign(planned.resources);
    if (!accumulated.ok()) {
      return accumulated.error();
    }
  }
  ResourceVector held;
  const CapacityLedger& current = *state.find_ledger(accelerator->id);
  for (std::size_t index = 0; index < kResourceDimensionCount; ++index) {
    const auto dimension = static_cast<ResourceDimension>(index);
    if (!current.total().has(dimension)) {
      continue;
    }
    const std::uint64_t value = current.bucket(CapacityBucket::Active).get(dimension) +
                                current.bucket(CapacityBucket::Draining).get(dimension) +
                                current.bucket(CapacityBucket::ReconfigurationHeld).get(dimension);
    const Status set = held.set(dimension, value);
    if (!set.ok()) {
      return set.error();
    }
  }
  ResourceVector hold;
  for (std::size_t index = 0; index < kResourceDimensionCount; ++index) {
    const auto dimension = static_cast<ResourceDimension>(index);
    if (!target_capacity.has(dimension)) {
      continue;
    }
    const std::uint64_t needed = target_capacity.get(dimension);
    const std::uint64_t available = held.get(dimension);
    const Status set = hold.set(dimension, needed > available ? needed - available : 0);
    if (!set.ok()) {
      return set.error();
    }
  }

  // Until the attempt is registered every refusal restores the partitions and
  // the ledger exactly as they were.
  std::vector<PartitionRecord> before;
  for (const PartitionRecord* record : affected) {
    before.push_back(*record);
  }
  const CapacityLedger ledger_before = current;
  const auto restore = [&]() {
    for (std::size_t index = 0; index < affected.size(); ++index) {
      *affected[index] = before[index];
    }
    state.ledgers[plan.binding.accelerator.value()] = ledger_before;
  };
  const Result<PartitionReservation> reservation = create_destructive_reservation_locked(
      state, *accelerator, affected, hold, true, now);
  if (!reservation.ok()) {
    return reservation.error();
  }
  PartitionReservation& stored = state.reservations.at(reservation.value().id.value());
  const std::uint64_t envelope = stored.plan.value();
  stored.plan = plan.id;
  stored.plan_generation = plan.generation;
  stored.planned_mutations =
      static_cast<std::uint32_t>(plan.planned_partitions.size() + affected.size());
  state.plans.erase(envelope);
  for (PartitionRecord* candidate : affected) {
    const Status moved = transition_partition(state, *candidate,
                                              PartitionState::ReconfigurationRequired,
                                              "device-wide reconfiguration attempt registered");
    if (!moved.ok()) {
      restore();
      state.reservations.erase(reservation.value().id.value());
      return moved.error();
    }
  }
  const Result<PartitionAttempt> registered =
      register_attempt_locked(state, stored, AttemptKind::ReconfigureLayout, WorkerId{},
                              WorkerBootId{}, now);
  if (!registered.ok()) {
    restore();
    state.reservations.erase(reservation.value().id.value());
    return registered.error();
  }
  const PartitionAttempt attempt = registered.value();
  const std::string stable_key = state.stable_keys[accelerator->id.value()];

  PartitionMutationRequest request;
  request.stable_key = stable_key;
  request.expected_boot = accelerator->boot_id;
  request.expected_accelerator_generation = accelerator->generation;
  request.expected_capability_generation = accelerator->capability.generation;
  request.coordinator_epoch = state.coordinator_epoch;
  request.worker = attempt.worker;
  request.worker_boot = attempt.worker_boot;
  request.attempt = attempt.id;
  request.idempotency_token = attempt.token;
  request.destructive = true;
  request.full_device_reconfiguration = true;
  for (const PlannedPartition& planned : plan.planned_partitions) {
    NativePartitionSpec spec;
    spec.vendor_native_profile = planned.vendor_native_profile;
    spec.profile = planned.profile;
    spec.resources = planned.resources;
    request.desired.push_back(std::move(spec));
  }
  for (const PartitionRecord* record : affected) {
    if (!record->native_identity.native_id.empty()) {
      request.remove_native_ids.push_back(record->native_identity.native_id);
    }
  }
  const auto consumed = state.plans.find(plan_id.value());
  if (consumed != state.plans.end()) {
    consumed->second.terminal = true;
  }
  lock.unlock();

  Result<BackendMutationResult> mutation = target->reconfigure_layout(request);
  BackendLayout observed;
  bool have_observed = false;
  if (mutation.ok() && mutation.value().accepted) {
    Result<BackendLayout> layout = target->query_layout(stable_key);
    if (layout.ok()) {
      observed = layout.value();
      have_observed = true;
    }
  }

  lock.lock();
  MutationOutcome outcome = apply_mutation_result_locked(
      state, attempt.id, mutation, have_observed ? &observed : nullptr, impl_->now());
  outcome.plan = plan_id;
  if (outcome.state == AttemptState::Failed) {
    // The backend applied nothing, so the partitions that were to be replaced
    // are what they were before.
    for (const PartitionRecord& earlier : before) {
      PartitionRecord* record = state.find_partition(earlier.id);
      if (record == nullptr || record->state != PartitionState::ReconfigurationRequired ||
          record->generation != earlier.generation) {
        continue;
      }
      const Status moved = transition_partition(state, *record, earlier.state,
                                                "device reconfiguration was refused");
      if (moved.ok()) {
        record->drain = earlier.drain;
      }
    }
  }
  return outcome;
}

// ---------------------------------------------------------------------------
// Drain
// ---------------------------------------------------------------------------

Status PartitionFabric::begin_drain(const PartitionId& partition_id, std::string reason) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  PartitionRecord* record = state.find_partition(partition_id);
  if (record == nullptr) {
    return failure(ErrorCode::NotFound, "partition is not known", partition_id.str());
  }
  if (record->state != PartitionState::Active && record->state != PartitionState::Degraded) {
    return failure(ErrorCode::InvalidTransition, "only an active partition can be drained",
                   std::string(partition_id.str()) + " is " + to_string(record->state));
  }
  std::uint32_t outstanding = 0;
  for (const auto& entry : state.assignments) {
    if (entry.second.partition == partition_id) {
      ++outstanding;
    }
  }
  const Status moved = transition_partition(state, *record, PartitionState::Draining,
                                            reason.empty() ? "drain requested" : reason);
  if (!moved.ok()) {
    return moved;
  }
  record->drain.state = DrainState::Draining;
  record->drain.outstanding_assignments = outstanding;
  record->drain.total_assignments = outstanding;
  record->drain.started_at_ms = impl_->now();
  record->drain.completed_at_ms = 0;
  record->drain.blocked_reason.clear();
  record->drain.blocker.clear();
  if (outstanding == 0) {
    record->drain.state = DrainState::DrainComplete;
    record->drain.completed_at_ms = impl_->now();
  }
  bump_state_generation(state);
  record_event(state, ExplanationCode::DrainStarted, partition_id.str(),
               "drain started with " + std::to_string(outstanding) + " outstanding assignments");
  return success();
}

Status PartitionFabric::begin_drain_accelerator(const AcceleratorId& accelerator_id,
                                                std::string reason) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  std::vector<PartitionId> targets;
  for (const auto& entry : state.partitions) {
    if (entry.second.accelerator != accelerator_id) {
      continue;
    }
    const PartitionState partition_state = entry.second.state;
    if (partition_state == PartitionState::Active || partition_state == PartitionState::Degraded) {
      targets.push_back(entry.second.id);
    }
  }
  if (targets.empty()) {
    return failure(ErrorCode::NotFound, "accelerator has no drainable partition",
                   accelerator_id.str());
  }
  for (const PartitionId partition_id : targets) {
    PartitionRecord* record = state.find_partition(partition_id);
    std::uint32_t outstanding = 0;
    for (const auto& entry : state.assignments) {
      if (entry.second.partition == partition_id) {
        ++outstanding;
      }
    }
    const Status moved = transition_partition(state, *record, PartitionState::Draining,
                                              reason.empty() ? "device drain requested" : reason);
    if (!moved.ok()) {
      return moved;
    }
    record->drain.state = outstanding == 0 ? DrainState::DrainComplete : DrainState::Draining;
    record->drain.outstanding_assignments = outstanding;
    record->drain.total_assignments = outstanding;
    record->drain.started_at_ms = impl_->now();
    record->drain.completed_at_ms = outstanding == 0 ? impl_->now() : 0;
    record_event(state, ExplanationCode::DrainStarted, partition_id.str(), "device drain started");
  }
  bump_state_generation(state);
  return success();
}

Status PartitionFabric::complete_drain(const PartitionId& partition_id) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  PartitionRecord* record = state.find_partition(partition_id);
  if (record == nullptr) {
    return failure(ErrorCode::NotFound, "partition is not known", partition_id.str());
  }
  if (record->state != PartitionState::Draining) {
    return failure(ErrorCode::InvalidTransition, "partition is not draining",
                   to_string(record->state));
  }
  std::uint32_t outstanding = 0;
  for (const auto& entry : state.assignments) {
    if (entry.second.partition == partition_id) {
      ++outstanding;
    }
  }
  record->drain.outstanding_assignments = outstanding;
  if (outstanding != 0) {
    record->drain.state = DrainState::DrainBlocked;
    record->drain.blocker = "outstanding-authoritative-assignments";
    record->drain.blocked_reason =
        "this runtime owns the partition-side drain gate, not workload migration";
    record_event(state, ExplanationCode::DrainBlocked, partition_id.str(),
                 record->drain.blocked_reason);
    return failure(ErrorCode::DrainRequired,
                   "drain cannot complete while assignments remain outstanding",
                   std::to_string(outstanding));
  }
  record->drain.state = DrainState::DrainComplete;
  record->drain.completed_at_ms = impl_->now();
  record->drain.blocker.clear();
  record->drain.blocked_reason.clear();
  bump_state_generation(state);
  record_event(state, ExplanationCode::DrainCompleted, partition_id.str(),
               "destructive mutation is now safe for this partition");
  return success();
}

Status PartitionFabric::cancel_drain(const PartitionId& partition_id) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  PartitionRecord* record = state.find_partition(partition_id);
  if (record == nullptr) {
    return failure(ErrorCode::NotFound, "partition is not known", partition_id.str());
  }
  if (record->state != PartitionState::Draining) {
    return failure(ErrorCode::InvalidTransition, "partition is not draining",
                   to_string(record->state));
  }
  if (!destruction_safe(state, *record) && record->drain.outstanding_assignments != 0) {
    return failure(ErrorCode::DrainRequired,
                   "drain cannot be cancelled while work still occupies the partition");
  }
  const Status moved = transition_partition(state, *record, PartitionState::Active,
                                            "drain cancelled");
  if (!moved.ok()) {
    return moved;
  }
  record->drain.state = DrainState::NotDraining;
  record->drain.started_at_ms = 0;
  record->drain.completed_at_ms = 0;
  record->drain.blocker.clear();
  record->drain.blocked_reason.clear();
  bump_state_generation(state);
  record_event(state, ExplanationCode::DrainProgressed, partition_id.str(), "drain cancelled");
  return success();
}

Result<DrainProgress> PartitionFabric::drain_progress(const PartitionId& partition_id) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const PartitionRecord* record = impl_->state.find_partition(partition_id);
  if (record == nullptr) {
    return make_error(ErrorCode::NotFound, "partition is not known", partition_id.str());
  }
  return record->drain;
}

// ---------------------------------------------------------------------------
// Admission
// ---------------------------------------------------------------------------

Result<AdmissionProbe> PartitionFabric::probe_admission(
    const WorkloadRequirement& requirement) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  return evaluate_admission(impl_->state, requirement, impl_->now());
}

Result<AdmissionDecision> PartitionFabric::admit(const WorkloadRequirement& requirement) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const std::uint64_t now = impl_->now();
  AdmissionDecision decision;
  decision.state_generation = state.state_generation;
  decision.coordinator_epoch = state.coordinator_epoch;
  decision.policy_generation = state.policy_generation;
  const Status open = check_open(state);
  if (!open.ok()) {
    decision.outcome = AdmissionOutcome::RejectedPolicy;
    decision.message = to_string(open.error());
    decision.explanation.add(ExplanationCode::RejectedPolicy, "runtime", decision.message);
    return decision;
  }
  const AdmissionProbe probe = evaluate_admission(state, requirement, now);
  decision.candidates_considered = probe.candidates_considered;
  decision.explanation = probe.explanation;
  if (probe.outcome != AdmissionOutcome::Admitted) {
    decision.outcome = probe.outcome;
    decision.message = to_string(probe.outcome);
    return decision;
  }
  // Revalidate immediately before authority is bound.
  PartitionRecord* record = state.find_partition(probe.partition);
  if (record == nullptr || record->state != PartitionState::Active) {
    decision.outcome = AdmissionOutcome::RejectedStaleAuthority;
    decision.message = "partition authority changed between evaluation and commit";
    decision.explanation.add(ExplanationCode::RejectedStaleEvidence, probe.partition.str(),
                             decision.message);
    return decision;
  }
  const AcceleratorRecord* accelerator = state.find_accelerator(record->accelerator);
  if (accelerator == nullptr) {
    decision.outcome = AdmissionOutcome::RejectedDeviceUnavailable;
    decision.message = "partition accelerator is no longer registered";
    return decision;
  }
  if (!accelerator->capability.supports_profile(record->profile)) {
    decision.outcome = AdmissionOutcome::RejectedCapability;
    decision.message = "device capability no longer publishes the partition profile";
    decision.explanation.add(ExplanationCode::RejectedCapabilityUnsupported, record->id.str(),
                             decision.message);
    return decision;
  }
  if (!requirement.isolation.required.is_subset_of(record->isolation.guarantees)) {
    decision.outcome = AdmissionOutcome::RejectedIsolation;
    decision.message = "partition isolation guarantees changed";
    return decision;
  }
  if (!requirement.minimum_resources.empty() &&
      !requirement.minimum_resources.is_subset_of(record->resources)) {
    decision.outcome = AdmissionOutcome::RejectedInsufficientResources;
    decision.message = "partition resources no longer satisfy the requirement";
    return decision;
  }
  if (state.assignments.size() >= state.limits.max_assignments) {
    decision.outcome = AdmissionOutcome::RejectedLimit;
    decision.message = "assignment registry is full";
    return decision;
  }
  const bool exclusive = requirement.exclusive || state.policy.exclusive_by_default;
  if (assignment_conflict(state, record->id, exclusive)) {
    decision.outcome = AdmissionOutcome::RejectedExclusiveConflict;
    decision.message = "partition already hosts an authoritative assignment";
    decision.explanation.add(ExplanationCode::RejectedPolicy, record->id.str(), decision.message);
    return decision;
  }
  const Result<PartitionAssignmentId> assignment_id = state.ids.allocate<PartitionAssignmentId>();
  if (!assignment_id.ok()) {
    decision.outcome = AdmissionOutcome::RejectedLimit;
    decision.message = to_string(assignment_id.error());
    return decision;
  }
  PartitionAssignment assignment;
  assignment.id = assignment_id.value();
  assignment.partition = record->id;
  assignment.partition_generation = record->generation;
  assignment.accelerator = record->accelerator;
  assignment.accelerator_generation = accelerator->generation;
  assignment.workload_id = requirement.workload_id;
  assignment.tenant_id = requirement.tenant_id;
  assignment.isolation = requirement.isolation;
  assignment.policy_generation = state.policy_generation;
  assignment.coordinator_epoch = state.coordinator_epoch;
  assignment.evidence_generation = record->evidence.generation;
  assignment.exclusive = exclusive;
  assignment.bound_at_ms = now;
  assignment.last_validated_at_ms = now;
  const Status validation = assignment.validate();
  if (!validation.ok()) {
    decision.outcome = AdmissionOutcome::RejectedInvalidRequest;
    decision.message = to_string(validation.error());
    return decision;
  }
  state.assignments[assignment.id.value()] = assignment;
  record->assignment_state = AssignmentState::Assigned;
  decision.outcome = AdmissionOutcome::Admitted;
  decision.partition = record->id;
  decision.partition_generation = record->generation;
  decision.assignment = assignment.id;
  decision.accelerator = record->accelerator;
  decision.accelerator_generation = accelerator->generation;
  decision.message = "workload admitted to partition " + record->id.str();
  decision.explanation.add(ExplanationCode::CommitAccepted, assignment.id.str(), decision.message);
  bump_state_generation(state);
  record_event(state, ExplanationCode::CommitAccepted, assignment.id.str(), decision.message);
  return decision;
}

Status PartitionFabric::bind_assignment(const PartitionAssignment& assignment) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const Status open = check_open(state);
  if (!open.ok()) {
    return open;
  }
  PartitionAssignment stored = assignment;
  if (!stored.id.valid()) {
    const Result<PartitionAssignmentId> id = state.ids.allocate<PartitionAssignmentId>();
    if (!id.ok()) {
      return id.error();
    }
    stored.id = id.value();
  }
  const Status validation = stored.validate();
  if (!validation.ok()) {
    return validation;
  }
  for (const std::string* text : {&stored.workload_id, &stored.tenant_id}) {
    if (text->size() > state.limits.max_name_bytes || !is_valid_utf8(*text)) {
      return failure(ErrorCode::InvalidArgument,
                     "assignment names a workload or tenant that cannot be recorded");
    }
  }
  if (state.assignments.count(stored.id.value()) != 0) {
    return failure(ErrorCode::AlreadyExists, "assignment identity is already bound",
                   stored.id.str());
  }
  if (stored.id.value() == UINT64_MAX) {
    return failure(ErrorCode::Overflow, "assignment identity exhausts the identity space");
  }
  PartitionRecord* record = state.find_partition(assignment.partition);
  if (record == nullptr) {
    return failure(ErrorCode::NotFound, "partition is not known", assignment.partition.str());
  }
  if (record->generation != assignment.partition_generation) {
    return failure(ErrorCode::StalePartitionGeneration,
                   "assignment targets a superseded partition generation",
                   assignment.partition.str());
  }
  if (record->state != PartitionState::Active) {
    return failure(ErrorCode::RevalidationRequired,
                   "assignment targets a partition that is not authoritative",
                   to_string(record->state));
  }
  const AcceleratorRecord* accelerator = state.find_accelerator(record->accelerator);
  if (accelerator == nullptr || stored.accelerator != record->accelerator ||
      stored.accelerator_generation != accelerator->generation) {
    return failure(ErrorCode::StaleGeneration,
                   "assignment does not name the current generation of the partition's device",
                   assignment.partition.str());
  }
  if (assignment_conflict(state, record->id,
                          stored.exclusive || state.policy.exclusive_by_default)) {
    return failure(ErrorCode::ReservationConflict,
                   "partition already hosts an assignment that excludes this one",
                   record->id.str());
  }
  if (state.assignments.size() >= state.limits.max_assignments) {
    return failure(ErrorCode::LimitExceeded, "assignment registry is full");
  }
  stored.exclusive = stored.exclusive || state.policy.exclusive_by_default;
  if (stored.id.value() >= state.ids.raw()) {
    // The identity was chosen by the caller: it must never be handed out again.
    (void)state.ids.restore_floor(stored.id.value() + 1);
  }
  state.assignments[stored.id.value()] = stored;
  record->assignment_state = AssignmentState::Assigned;
  bump_state_generation(state);
  return success();
}

Status PartitionFabric::unbind_assignment(const PartitionAssignmentId& assignment_id,
                                          std::string reason) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const auto it = state.assignments.find(assignment_id.value());
  if (it == state.assignments.end()) {
    return failure(ErrorCode::NotFound, "assignment is not known", assignment_id.str());
  }
  const PartitionId partition_id = it->second.partition;
  state.assignments.erase(it);
  PartitionRecord* record = state.find_partition(partition_id);
  if (record != nullptr) {
    std::size_t remaining = 0;
    for (const auto& entry : state.assignments) {
      if (entry.second.partition == partition_id) {
        ++remaining;
      }
    }
    record->assignment_state =
        remaining == 0 ? AssignmentState::Unassigned : AssignmentState::Assigned;
    if (record->drain.state == DrainState::Draining ||
        record->drain.state == DrainState::DrainBlocked) {
      record->drain.outstanding_assignments = static_cast<std::uint32_t>(remaining);
      if (remaining == 0) {
        record->drain.state = DrainState::DrainComplete;
        record->drain.completed_at_ms = impl_->now();
        record->drain.blocker.clear();
        record->drain.blocked_reason.clear();
        record_event(state, ExplanationCode::DrainCompleted, partition_id.str(),
                     "drain completed after the last assignment was released");
      }
    }
  }
  bump_state_generation(state);
  record_event(state, ExplanationCode::ReleaseAccepted, assignment_id.str(),
               reason.empty() ? "assignment released" : reason);
  return success();
}

std::vector<PartitionAssignment> PartitionFabric::assignments_of(
    const PartitionId& partition_id) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  std::vector<PartitionAssignment> out;
  for (const auto& entry : impl_->state.assignments) {
    if (entry.second.partition == partition_id) {
      out.push_back(entry.second);
    }
  }
  return out;
}

// ---------------------------------------------------------------------------
// Worker incarnation and coordinator epoch
// ---------------------------------------------------------------------------

Status PartitionFabric::note_worker(const WorkerRecord& worker) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  if (!worker.id.valid() || !worker.boot.valid()) {
    return failure(ErrorCode::InvalidArgument,
                   "worker registration requires both a worker identity and a boot identity");
  }
  if (worker.backend.size() > state.limits.max_metadata_bytes || !is_valid_utf8(worker.backend)) {
    return failure(ErrorCode::InvalidArgument, "worker backend name is not usable",
                   worker.id.str());
  }
  const auto fenced_boots = state.fenced_boots.find(worker.id.value());
  if (fenced_boots != state.fenced_boots.end() &&
      fenced_boots->second.count(worker.boot.value()) != 0) {
    // Fencing is permanent for a boot identity: a superseded incarnation that
    // registers again must not fence its successor either.
    record_event(state, ExplanationCode::StaleWorkerRejected, worker.id.str(),
                 "a fenced incarnation tried to register again");
    return failure(ErrorCode::Fenced, "worker incarnation is fenced", worker.boot.hex());
  }
  if (worker.id.value() == UINT64_MAX) {
    return failure(ErrorCode::Overflow, "worker identity exhausts the identity space");
  }
  auto existing = state.workers.find(worker.id.value());
  if (existing == state.workers.end() && state.workers.size() >= state.limits.max_workers) {
    // A fenced incarnation can never come back, so its slot belongs to the next
    // worker. The one that was fenced first goes.
    auto oldest = state.workers.end();
    for (auto it = state.workers.begin(); it != state.workers.end(); ++it) {
      if (it->second.fenced && (oldest == state.workers.end() ||
                                it->second.fenced_at_ms < oldest->second.fenced_at_ms)) {
        oldest = it;
      }
    }
    if (oldest == state.workers.end()) {
      return failure(ErrorCode::LimitExceeded, "worker registry is full");
    }
    state.workers.erase(oldest);
  }
  if (existing != state.workers.end() && existing->second.boot != worker.boot) {
    // A replacement incarnation permanently fences the previous boot identity.
    const WorkerBootId previous_boot = existing->second.boot;
    record_event(state, ExplanationCode::WorkerFenced, worker.id.str(),
                 "previous boot " + previous_boot.hex() + " fenced");
    (void)fence_worker_locked(state, worker.id, previous_boot, impl_->now(),
                              "worker reincarnated under a fresh boot identity");
  }
  if (worker.id.value() >= state.ids.raw()) {
    // The identity was chosen by the worker: it must never be handed out again.
    (void)state.ids.restore_floor(worker.id.value() + 1);
  }
  WorkerRecord stored = worker;
  stored.fenced = false;
  stored.coordinator_epoch = state.coordinator_epoch;
  state.workers[stored.id.value()] = stored;
  bump_state_generation(state);
  record_event(state, ExplanationCode::RankingFactor, stored.id.str(),
               "worker registered with boot " + stored.boot.hex());
  return success();
}

Status PartitionFabric::note_worker_seen(const WorkerId& worker, const WorkerBootId& worker_boot,
                                         std::uint64_t at_ms) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  WorkerRecord* record = impl_->state.find_worker(worker);
  if (record == nullptr) {
    return failure(ErrorCode::NotFound, "worker is not registered", worker.str());
  }
  if (record->boot != worker_boot) {
    return failure(ErrorCode::StaleWorker, "worker boot identity is not current",
                   worker_boot.hex());
  }
  if (record->fenced) {
    return failure(ErrorCode::Fenced, "worker incarnation is fenced", worker_boot.hex());
  }
  record->last_seen_ms = at_ms;
  record->alive = true;
  return success();
}

Status PartitionFabric::fence_worker(const WorkerId& worker, const WorkerBootId& worker_boot,
                                     std::string reason) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  return fence_worker_locked(impl_->state, worker, worker_boot, impl_->now(), std::move(reason));
}

namespace {

/// Moves to a newer epoch. Everything that was authorised under an older one
/// loses its authority in the same step.
void enter_coordinator_epoch_locked(FabricState& state, const CoordinatorEpoch& epoch,
                                    std::uint64_t now) {
  state.coordinator_epoch = epoch;
  for (auto& entry : state.attempts) {
    if (attempt_in_flight(entry.second) && entry.second.coordinator_epoch != epoch) {
      lose_attempt_locked(state, entry.second,
                          "coordinator epoch advanced while this attempt was in flight", now);
      record_event(state, ExplanationCode::StaleEpochRejected, entry.second.id.str(),
                   entry.second.detail);
    }
  }
  for (auto& entry : state.reservations) {
    PartitionReservation& reservation = entry.second;
    if (!reservation_is_terminal(reservation.lifecycle) &&
        reservation.coordinator_epoch != epoch) {
      (void)fence_reservation_locked(
          state, reservation,
          "coordinator epoch advanced; reservations from an older epoch lose authority", now);
    }
  }
  for (auto& entry : state.workers) {
    if (entry.second.coordinator_epoch != epoch) {
      entry.second.alive = false;
    }
  }
  bump_state_generation(state);
  record_event(state, ExplanationCode::StaleEpochRejected, "coordinator",
               "epoch advanced to " + std::to_string(epoch.value()));
}

}  // namespace

Result<CoordinatorEpoch> PartitionFabric::advance_coordinator_epoch() {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const Result<CoordinatorEpoch> next = state.coordinator_epoch.next();
  if (!next.ok()) {
    return next.error();
  }
  enter_coordinator_epoch_locked(state, next.value(), impl_->now());
  return state.coordinator_epoch;
}

Status PartitionFabric::install_coordinator_epoch(const CoordinatorEpoch& epoch) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  if (epoch < state.coordinator_epoch) {
    return failure(ErrorCode::GenerationRegression, "coordinator epoch would regress",
                   std::to_string(epoch.value()));
  }
  if (epoch != state.coordinator_epoch) {
    enter_coordinator_epoch_locked(state, epoch, impl_->now());
  }
  return success();
}

// ---------------------------------------------------------------------------
// Reconciliation
// ---------------------------------------------------------------------------

namespace {

void add_finding(ReconciliationReport& report, ReconciliationFindingKind kind,
                 ReconciliationSeverity severity, const AcceleratorId& accelerator,
                 const PartitionId& partition, PartitionGeneration generation,
                 PartitionState resulting_state, std::string native_id, std::string detail) {
  ReconciliationFinding finding;
  finding.kind = kind;
  finding.severity = severity;
  finding.accelerator = accelerator;
  finding.partition = partition;
  finding.expected_generation = generation;
  finding.resulting_state = resulting_state;
  finding.native_id = std::move(native_id);
  finding.detail = std::move(detail);
  report.findings.push_back(std::move(finding));
}

void finish_report(const FabricState& state, ReconciliationReport& report) {
  if (report.findings.size() > state.limits.max_reconciliation_findings) {
    report.findings.resize(state.limits.max_reconciliation_findings);
  }
  report.explanation.set_summary(report.summary());
}

/// Every partition of a device that is gone goes offline; reservations on it
/// that never reached the device are fenced.
void reconcile_missing_device(FabricState& state, AcceleratorRecord& accelerator,
                              ReconciliationReport& report, std::uint64_t now) {
  for (auto& entry : state.reservations) {
    if (entry.second.accelerator == accelerator.id &&
        !reservation_is_terminal(entry.second.lifecycle) &&
        !reservation_in_flight(state, entry.second)) {
      (void)fence_reservation_locked(state, entry.second, "device is no longer present", now);
    }
  }
  for (auto& entry : state.partitions) {
    PartitionRecord& record = entry.second;
    if (record.accelerator != accelerator.id || !occupies_device(record.state) ||
        record.state == PartitionState::Offline) {
      continue;
    }
    const Status moved = transition_partition(state, record, PartitionState::Offline,
                                              "device is no longer present");
    add_finding(report, ReconciliationFindingKind::DeviceGone, ReconciliationSeverity::Critical,
                accelerator.id, record.id, record.generation, record.state,
                record.native_identity.native_id,
                moved.ok() ? "device is not present; partition authority is offline"
                           : to_string(moved.error()));
  }
  report.revalidation_required = true;
  accelerator.evidence.observed = false;
  report.explanation.add(ExplanationCode::ReconciledDeviceGone, accelerator.id.str(),
                         "backend reported the device absent");
  finish_report(state, report);
  bump_state_generation(state);
  record_event(state, ExplanationCode::ReconciledDeviceGone, accelerator.id.str(),
               report.summary());
}

/// Retires a partition the observed hardware no longer contains.
void retire_missing_partition(FabricState& state, PartitionRecord& record,
                              ReconciliationReport& report, std::uint64_t now) {
  CapacityLedger* ledger = state.find_ledger(record.accelerator);
  const std::optional<CapacityBucket> held = record.held_bucket;
  record.held_bucket.reset();
  if (ledger != nullptr && held.has_value()) {
    const Status released = ledger->move_between(*held, CapacityBucket::Free, record.resources);
    if (!released.ok()) {
      add_finding(report, ReconciliationFindingKind::LedgerMismatch,
                  ReconciliationSeverity::Critical, record.accelerator, record.id,
                  record.generation, PartitionState::RevalidationRequired, {},
                  to_string(released.error()));
    }
  }
  supersede_partition_generation(state, record);
  record.state = PartitionState::Retired;
  record.last_transition_at_ms = now;
  record.last_transition_reason = "observed hardware no longer contains this partition";
  record.assignment_state = AssignmentState::Unassigned;
  record.drain = DrainProgress{};
  ++report.missing;
  report.layout_changed = true;
  add_finding(report, ReconciliationFindingKind::PartitionMissing,
              ReconciliationSeverity::Material, record.accelerator, record.id, record.generation,
              PartitionState::Retired, record.native_identity.native_id,
              "partition disappeared from observed hardware; capacity returned to free");
  for (auto it = state.assignments.begin(); it != state.assignments.end();) {
    if (it->second.partition != record.id) {
      ++it;
      continue;
    }
    add_finding(report, ReconciliationFindingKind::AssignmentOrphaned,
                ReconciliationSeverity::Critical, record.accelerator, record.id,
                record.generation, PartitionState::Retired, {},
                "assignment " + it->second.id.str() + " removed with its partition");
    it = state.assignments.erase(it);
  }
}

/// Decides one attempt with an unknown outcome from observed reality. Native
/// partitions that already belong to a logical partition are in claimed and
/// never count as the attempt's result.
void reconcile_attempt(FabricState& state, PartitionAttempt& attempt,
                       const AcceleratorRecord& accelerator, const BackendLayout& observed,
                       std::vector<std::string>& claimed, ReconciliationReport& report,
                       std::uint64_t now) {
  PartitionReservation* reservation = state.find_reservation(attempt.reservation);
  // Authority returns only when the attempt was dispatched to the device
  // incarnation that was observed and its profiles are still published.
  const bool authoritative =
      attempt.accelerator_generation == accelerator.generation &&
      accelerator.capability.declares_supported() &&
      std::all_of(attempt.desired.begin(), attempt.desired.end(),
                  [&accelerator](const PlannedPartition& planned) {
                    return accelerator.capability.supports_profile(planned.profile);
                  });
  bool present = false;
  if (attempt.kind == AttemptKind::DestroyPartition) {
    // A destroyed partition that is gone was retired above; one that is still
    // there keeps its identity and its capacity.
    present = std::none_of(
        attempt.partitions.begin(), attempt.partitions.end(), [&](const PartitionId id) {
          const PartitionRecord* record = state.find_partition(id);
          return record != nullptr &&
                 find_native(observed, record->native_identity.native_id) != nullptr;
        });
  } else if (attempt.kind == AttemptKind::CreatePartition) {
    // The attempt's own logical identities adopt the physical partitions it
    // produced, so one physical partition is never represented twice.
    std::vector<std::string> foreign;
    for (const std::string& native_id : claimed) {
      if (std::none_of(attempt.partitions.begin(), attempt.partitions.end(),
                       [&](const PartitionId id) {
                         const PartitionRecord* record = state.find_partition(id);
                         return record != nullptr &&
                                record->native_identity.native_id == native_id;
                       })) {
        foreign.push_back(native_id);
      }
    }
    const std::vector<const BackendNativePartition*> natives =
        attempt.desired.size() == attempt.partitions.size()
            ? match_natives(observed, attempt.desired, {}, foreign)
            : std::vector<const BackendNativePartition*>{};
    present = !natives.empty();
    for (std::size_t index = 0; index < attempt.partitions.size(); ++index) {
      PartitionRecord* record = state.find_partition(attempt.partitions[index]);
      if (record == nullptr || !occupies_device(record->state)) {
        continue;
      }
      if (!present) {
        const Status moved = transition_partition(state, *record, PartitionState::Unpartitioned,
                                                  "reconciled: the mutation did not take effect");
        if (moved.ok()) {
          supersede_partition_generation(state, *record);
          record->native_identity = PartitionNativeIdentity{};
        }
        continue;
      }
      bind_native_identity(*record, *natives[index], accelerator, observed);
      claimed.push_back(natives[index]->native_id);
      stamp_partition_evidence(state, *record, accelerator, now, observed.evidence.provenance,
                               observed.evidence.source);
      record->accelerator_generation = accelerator.generation;
      record->accelerator_boot = accelerator.boot_id;
      const Status moved = authoritative
                               ? transition_partition(state, *record, PartitionState::Active,
                                                      "reconciled with observed hardware")
                               : failure(ErrorCode::RevalidationRequired,
                                         "the attempt no longer has the authority to publish it");
      if (moved.ok()) {
        ++report.adopted;
      } else {
        report.revalidation_required = true;
        add_finding(report, ReconciliationFindingKind::GenerationUncorrelatable,
                    ReconciliationSeverity::Material, accelerator.id, record->id,
                    record->generation, record->state, record->native_identity.native_id,
                    to_string(moved.error()));
      }
    }
  } else {
    // A reconfiguration took effect only when the device holds exactly its
    // target layout and nothing of the layout it replaced.
    if (observed.partitions.size() == attempt.desired.size()) {
      const std::vector<const BackendNativePartition*> natives =
          match_natives(observed, attempt.desired, {}, claimed);
      if (!natives.empty() && authoritative) {
        std::vector<PartitionId> created;
        std::vector<PartitionGeneration> fenced;
        const Status committed = commit_reconfiguration(
            state, reservation, attempt, accelerator, observed, natives,
            "created by a reconciled device reconfiguration", now, created, fenced);
        if (committed.ok()) {
          present = true;
          report.layout_changed = true;
          report.adopted += static_cast<std::uint32_t>(created.size());
          for (const BackendNativePartition* native : natives) {
            claimed.push_back(native->native_id);
          }
        } else {
          add_finding(report, ReconciliationFindingKind::LedgerMismatch,
                      ReconciliationSeverity::Critical, accelerator.id, PartitionId{},
                      PartitionGeneration{}, PartitionState::RevalidationRequired, {},
                      to_string(committed.error()));
        }
      }
    }
  }
  attempt.state = AttemptState::Reconciled;
  attempt.settled_at_ms = now;
  attempt.observed_native_layout_digest =
      observed.stable_key + ":" + std::to_string(observed.partitions.size());
  attempt.detail = present ? "reconciled: the intended physical result is present"
                           : "reconciled: the intended physical result is absent";
  if (reservation != nullptr) {
    if (reservation->destructive) {
      // The additional capacity a destructive change held is decided with it.
      const Status released = return_reservation_capacity(state, *reservation, attempt.detail, now);
      if (!released.ok()) {
        record_event(state, ExplanationCode::AccountingViolation, reservation->id.str(),
                     to_string(released.error()));
      }
    }
    if (!reservation_is_terminal(reservation->lifecycle)) {
      reservation->lifecycle =
          present ? ReservationLifecycle::Committed : ReservationLifecycle::Released;
      reservation->reason =
          present ? "committed after reconciliation" : "released after reconciliation";
      reservation->updated_at_ms = now;
    }
  }
  report.explanation.add(ExplanationCode::ReconciliationRequired, attempt.id.str(),
                         present ? "ambiguous mutation resolved: intended result present"
                                 : "ambiguous mutation resolved: intended result absent");
  report.reconciliation_required = true;
  record_event(state, ExplanationCode::ReconciliationRequired, attempt.id.str(), attempt.detail);
}

/// Records a physical partition nothing explains. Its capacity is held
/// conservatively so the ledger never hands it out, and it is authoritative
/// only when policy allows external adoption.
void record_unexpected_partition(FabricState& state, const AcceleratorRecord& accelerator,
                                 const BackendLayout& observed,
                                 const BackendNativePartition& native,
                                 ReconciliationReport& report, std::uint64_t now) {
  ++report.unexpected;
  report.layout_changed = true;
  const Status room = make_room_for_partitions(state, 1);
  const Result<PartitionId> partition_id =
      room.ok() ? state.ids.allocate<PartitionId>() : Result<PartitionId>(room.error());
  if (!partition_id.ok()) {
    report.reconciliation_required = true;
    report.revalidation_required = true;
    add_finding(report, ReconciliationFindingKind::PartitionUnexpected,
                ReconciliationSeverity::Critical, accelerator.id, PartitionId{},
                PartitionGeneration{}, PartitionState::RevalidationRequired, native.native_id,
                "externally created partition cannot be recorded: " +
                    to_string(partition_id.error()));
    return;
  }
  PartitionRecord record = record_for_native(state, partition_id.value(), accelerator, observed,
                                             native, native.profile, now);
  record.externally_observed = true;
  record.state = PartitionState::RevalidationRequired;
  record.last_transition_reason = "observed physical partition";
  const bool adopt = state.policy.allow_external_adoption &&
                     accelerator.capability.declares_supported() &&
                     accelerator.capability.supports_profile(native.profile);
  CapacityLedger* ledger = state.find_ledger(accelerator.id);
  const CapacityBucket bucket =
      adopt ? CapacityBucket::Active : CapacityBucket::ReconfigurationHeld;
  if (ledger != nullptr &&
      ledger->move_between(CapacityBucket::Free, bucket, native.resources).ok()) {
    record.held_bucket = bucket;
    if (adopt) {
      record.state = PartitionState::Active;
    }
  } else {
    add_finding(report, ReconciliationFindingKind::LedgerMismatch,
                ReconciliationSeverity::Critical, accelerator.id, record.id, record.generation,
                record.state, native.native_id,
                "unexplained physical partition consumes capacity the ledger believed free");
  }
  stamp_partition_evidence(state, record, accelerator, now, observed.evidence.provenance,
                           observed.evidence.source);
  state.partitions[record.id.value()] = record;
  const bool adopted = record.state == PartitionState::Active;
  add_finding(report, ReconciliationFindingKind::PartitionUnexpected,
              adopted ? ReconciliationSeverity::Attention : ReconciliationSeverity::Material,
              accelerator.id, record.id, record.generation, record.state, native.native_id,
              adopted ? "externally created partition adopted under policy"
                      : "externally created partition is recorded but not authoritative");
  if (adopted) {
    ++report.adopted;
    report.explanation.add(ExplanationCode::ExternalAdoption, record.id.str(),
                           "adopted after reconciliation");
  } else {
    report.revalidation_required = true;
  }
}

Result<ReconciliationReport> reconcile_locked(FabricState& state,
                                              const AcceleratorId& accelerator_id,
                                              const BackendLayout& observed, std::uint64_t now) {
  AcceleratorRecord* accelerator = state.find_accelerator(accelerator_id);
  if (accelerator == nullptr) {
    return make_error(ErrorCode::NotFound, "accelerator is not registered", accelerator_id.str());
  }
  const Status usable = check_observation(state, *accelerator, observed);
  if (!usable.ok()) {
    return usable.error();
  }
  const Result<ReconciliationId> report_id = state.ids.allocate<ReconciliationId>();
  if (!report_id.ok()) {
    return report_id.error();
  }
  ReconciliationReport report;
  report.id = report_id.value();
  report.accelerator = accelerator_id;
  report.accelerator_generation = accelerator->generation;
  report.capability_generation = accelerator->capability.generation;
  report.device_present = observed.device_present;

  if (!observed.device_present) {
    reconcile_missing_device(state, *accelerator, report, now);
    return report;
  }

  if (observed.boot_id.valid() && accelerator->boot_id.valid() &&
      observed.boot_id != accelerator->boot_id) {
    const Result<AcceleratorGeneration> next = accelerator->generation.next();
    if (!next.ok()) {
      return next.error();
    }
    const Result<CapabilityGeneration> capability_next =
        accelerator->capability.generation.known()
            ? accelerator->capability.generation.next()
            : Result<CapabilityGeneration>(CapabilityGeneration::unknown());
    if (!capability_next.ok()) {
      return capability_next.error();
    }
    accelerator->generation = next.value();
    accelerator->boot_id = observed.boot_id;
    // Capability is unknown until it is published again. Its generation still
    // moves on: starting over would make plans of an earlier one look current.
    accelerator->capability.support = PartitionSupportState::Unknown;
    accelerator->capability.generation = capability_next.value();
    accelerator->capability.device_generation = next.value();
    report.accelerator_generation = next.value();
    report.capability_generation = capability_next.value();
    report.device_generation_changed = true;
    report.capability_changed = true;
    device_reset_locked(state, accelerator_id, "device incarnation changed", now);
    add_finding(report, ReconciliationFindingKind::DeviceReset, ReconciliationSeverity::Critical,
                accelerator_id, PartitionId{}, PartitionGeneration{}, PartitionState::Offline, {},
                "device incarnation changed: " + observed.boot_id.hex());
  }
  if (!observed.physical_totals.empty() &&
      accelerator->physical_totals != observed.physical_totals) {
    add_finding(report, ReconciliationFindingKind::LedgerMismatch,
                ReconciliationSeverity::Critical, accelerator_id, PartitionId{},
                PartitionGeneration{}, PartitionState::Offline, {},
                "observed physical capacity differs from the registered capacity");
    report.capability_changed = true;
  }
  const bool supported = accelerator->capability.declares_supported();
  if (!supported) {
    add_finding(report, ReconciliationFindingKind::DeviceNotPartitionCapable,
                ReconciliationSeverity::Material, accelerator_id, PartitionId{},
                PartitionGeneration{}, PartitionState::Offline, {},
                "device is not partition capable under current capability evidence");
  }

  std::vector<std::string> claimed;
  for (auto& entry : state.partitions) {
    PartitionRecord& record = entry.second;
    if (record.accelerator != accelerator_id || !occupies_device(record.state)) {
      continue;
    }
    if (record.native_identity.native_id.empty()) {
      // A reservation that was never dispatched has no physical partition to
      // find, and one whose attempt is in flight is decided by that attempt.
      if (record.state == PartitionState::PlanPending ||
          record.state == PartitionState::Reserved || record.state == PartitionState::Creating) {
        continue;
      }
      if (supported && record.state != PartitionState::RevalidationRequired) {
        const Status moved = transition_partition(state, record,
                                                  PartitionState::RevalidationRequired,
                                                  "partition generation cannot be correlated "
                                                  "with observed hardware");
        add_finding(report, ReconciliationFindingKind::GenerationUncorrelatable,
                    ReconciliationSeverity::Material, accelerator_id, record.id, record.generation,
                    PartitionState::RevalidationRequired, {},
                    moved.ok() ? "durable record carries no verified physical identity"
                               : to_string(moved.error()));
        report.revalidation_required = true;
      }
      continue;
    }
    const BackendNativePartition* native = find_native(observed, record.native_identity.native_id);
    if (native == nullptr) {
      retire_missing_partition(state, record, report, now);
      continue;
    }
    claimed.push_back(native->native_id);
    const PartitionProfile* profile = state.find_profile(record.profile);
    const bool profile_matches = (profile == nullptr || native->vendor_native_profile.empty() ||
                                  native->vendor_native_profile == profile->vendor_native) &&
                                 native->resources == record.resources;
    if (!profile_matches) {
      ++report.fenced;
      report.revalidation_required = true;
      std::string detail = "observed profile differs from the recorded profile";
      if (record.state != PartitionState::RevalidationRequired) {
        const Status moved = transition_partition(state, record,
                                                  PartitionState::RevalidationRequired, detail);
        if (!moved.ok()) {
          detail = to_string(moved.error());
        }
      }
      add_finding(report, ReconciliationFindingKind::ProfileChanged,
                  ReconciliationSeverity::Material, accelerator_id, record.id, record.generation,
                  PartitionState::RevalidationRequired, native->native_id, detail);
      continue;
    }
    ++report.matched;
    stamp_partition_evidence(state, record, *accelerator, now, observed.evidence.provenance,
                             observed.evidence.source);
    if (record.state == PartitionState::Offline) {
      (void)transition_partition(state, record, PartitionState::RevalidationRequired,
                                 "device reappeared; authority must be revalidated");
      report.revalidation_required = true;
      add_finding(report, ReconciliationFindingKind::PartitionMatches,
                  ReconciliationSeverity::Attention, accelerator_id, record.id, record.generation,
                  PartitionState::RevalidationRequired, native->native_id,
                  "device reappeared; partition authority requires revalidation");
      continue;
    }
    if (record.state != PartitionState::RevalidationRequired) {
      add_finding(report, ReconciliationFindingKind::PartitionMatches,
                  ReconciliationSeverity::Informational, accelerator_id, record.id,
                  record.generation, record.state, native->native_id,
                  "durable record matches observed hardware");
      continue;
    }
    // The partition was just observed on the current device incarnation, so an
    // authorised decision about it is a decision about that incarnation.
    record.accelerator_generation = accelerator->generation;
    record.accelerator_boot = accelerator->boot_id;
    if (state.policy.allow_external_adoption && supported &&
        accelerator->capability.supports_profile(record.profile)) {
      const Status moved = transition_partition(state, record, PartitionState::Active,
                                                "adopted after reconciliation");
      if (moved.ok()) {
        record.externally_observed = true;
        ++report.adopted;
        add_finding(report, ReconciliationFindingKind::PartitionMatches,
                    ReconciliationSeverity::Attention, accelerator_id, record.id,
                    record.generation, PartitionState::Active, native->native_id,
                    "externally observed partition adopted under policy");
        report.explanation.add(ExplanationCode::ExternalAdoption, record.id.str(),
                               "adopted after reconciliation");
        continue;
      }
      add_finding(report, ReconciliationFindingKind::PartitionMatches,
                  ReconciliationSeverity::Material, accelerator_id, record.id, record.generation,
                  PartitionState::RevalidationRequired, native->native_id,
                  to_string(moved.error()));
    } else {
      add_finding(report, ReconciliationFindingKind::PartitionMatches,
                  ReconciliationSeverity::Attention, accelerator_id, record.id, record.generation,
                  PartitionState::RevalidationRequired, native->native_id,
                  "physical partition matches, but current authority requires an explicit "
                  "authorised decision before it is restored");
    }
    report.revalidation_required = true;
  }

  // Resolve unsettled attempts against observed physical reality before any
  // unexplained partition is recorded. This is the only place where an
  // ambiguous mutation is decided, and each one is decided exactly once.
  for (auto& entry : state.attempts) {
    if (entry.second.accelerator == accelerator_id &&
        entry.second.state == AttemptState::OutcomeUnknown) {
      reconcile_attempt(state, entry.second, *accelerator, observed, claimed, report, now);
    }
  }

  const bool in_flight = device_has_attempt_in_flight(state, accelerator_id);
  for (const BackendNativePartition& native : observed.partitions) {
    if (is_claimed(claimed, native.native_id)) {
      continue;
    }
    if (in_flight) {
      // It may be the result of the attempt that is being applied right now.
      // Recording it here as well would represent it twice.
      ++report.unexpected;
      report.reconciliation_required = true;
      report.revalidation_required = true;
      add_finding(report, ReconciliationFindingKind::PartitionUnexpected,
                  ReconciliationSeverity::Attention, accelerator_id, PartitionId{},
                  PartitionGeneration{}, PartitionState::RevalidationRequired, native.native_id,
                  "observed while a physical attempt is in flight; decided when it settles");
      continue;
    }
    record_unexpected_partition(state, *accelerator, observed, native, report, now);
  }

  accelerator->evidence = observed.evidence;
  const Result<EvidenceGeneration> evidence_next = accelerator->evidence.generation.known()
                                                        ? accelerator->evidence.generation.next()
                                                        : Result<EvidenceGeneration>(
                                                              EvidenceGeneration::first());
  ensure_evidence(accelerator->evidence, accelerator->provenance, accelerator->backend,
                  state.policy.max_evidence_age_ms == 0 ? 30'000 : state.policy.max_evidence_age_ms,
                  now, evidence_next.ok() ? evidence_next.value() : EvidenceGeneration::first());
  report.explanation.add(ExplanationCode::ReconciledMatch, accelerator_id.str(),
                         "matched=" + std::to_string(report.matched) + " missing=" +
                             std::to_string(report.missing) + " unexpected=" +
                             std::to_string(report.unexpected));
  finish_report(state, report);
  bump_state_generation(state);
  record_event(state, ExplanationCode::ReconciledMatch, accelerator_id.str(), report.summary());
  return report;
}

}  // namespace

Result<ReconciliationReport> PartitionFabric::reconcile(const AcceleratorId& accelerator_id,
                                                       const BackendLayout& observed) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  return reconcile_locked(impl_->state, accelerator_id, observed, impl_->now());
}

std::uint64_t PartitionFabric::layout_sequence(const AcceleratorId& accelerator_id) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const auto it = impl_->state.layout_sequence.find(accelerator_id.value());
  return it == impl_->state.layout_sequence.end() ? 0 : it->second;
}

Result<ReconciliationReport> PartitionFabric::reconcile_since(const AcceleratorId& accelerator_id,
                                                             const BackendLayout& observed,
                                                             std::uint64_t sequence) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const auto it = impl_->state.layout_sequence.find(accelerator_id.value());
  if ((it == impl_->state.layout_sequence.end() ? 0 : it->second) != sequence) {
    return make_error(ErrorCode::StaleEvidence,
                      "the device layout changed after this observation was requested",
                      accelerator_id.str());
  }
  return reconcile_locked(impl_->state, accelerator_id, observed, impl_->now());
}

Result<ReconciliationReport> PartitionFabric::reconcile_with_backend(AcceleratorBackend& backend,
                                                                    std::string_view stable_key) {
  const std::string key(stable_key);
  const Result<AcceleratorId> accelerator = accelerator_for_key(key);
  if (!accelerator.ok()) {
    return accelerator.error();
  }
  for (;;) {
    // The query runs without the lock. When a mutation was registered or
    // settled meanwhile the answer may be older than the state, so the device
    // is asked again.
    const std::uint64_t sequence = layout_sequence(accelerator.value());
    Result<BackendLayout> layout = backend.query_layout(key);
    if (!layout.ok()) {
      return make_error(ErrorCode::BackendFailure, "layout query failed",
                        to_string(layout.error()));
    }
    Result<ReconciliationReport> report =
        reconcile_since(accelerator.value(), layout.value(), sequence);
    if (report.ok() || report.error().code != ErrorCode::StaleEvidence) {
      return report;
    }
  }
}

Result<ReconciliationReport> PartitionFabric::refresh_layout(AcceleratorBackend& backend,
                                                             std::string_view stable_key) {
  return reconcile_with_backend(backend, stable_key);
}

Result<AcceleratorId> PartitionFabric::accelerator_for_key(std::string_view stable_key) const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const auto it = impl_->state.key_index.find(std::string(stable_key));
  if (it == impl_->state.key_index.end()) {
    return make_error(ErrorCode::NotFound, "accelerator key is not registered",
                      std::string(stable_key));
  }
  return it->second;
}

Result<ReconciliationReport> PartitionFabric::reconcile_with_backend_key(
    const BackendLayout& observed) {
  Result<AcceleratorId> accelerator = accelerator_for_key(observed.stable_key);
  if (!accelerator.ok()) {
    return accelerator.error();
  }
  return reconcile(accelerator.value(), observed);
}

Result<PartitionReservation> PartitionFabric::create_destruction_reservation(
    const PartitionId& partition) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  FabricState& state = impl_->state;
  const Status open = check_open(state);
  if (!open.ok()) {
    return open.error();
  }
  PartitionRecord* record = nullptr;
  AcceleratorRecord* accelerator = nullptr;
  const Status destructible = check_destructible(state, partition, record, accelerator);
  if (!destructible.ok()) {
    return destructible.error();
  }
  // The destruction is delegated to the worker incarnation that owns the
  // device, exactly as a creation is.
  const auto owner = state.accelerator_owner.find(accelerator->id.value());
  const bool owned = owner != state.accelerator_owner.end();
  if (owned && !worker_is_current(state, owner->second.id, owner->second.boot)) {
    return make_error(ErrorCode::StaleWorker,
                      "the worker incarnation that owned the device is gone",
                      owner->second.boot.hex());
  }
  const Result<PartitionReservation> created = create_destructive_reservation_locked(
      state, *accelerator, {record}, ResourceVector{}, false, impl_->now());
  if (!created.ok() || !owned) {
    return created;
  }
  PartitionReservation& reservation = state.reservations.at(created.value().id.value());
  reservation.worker = owner->second.id;
  reservation.worker_boot = owner->second.boot;
  return reservation;
}

// ---------------------------------------------------------------------------
// Persistence
// ---------------------------------------------------------------------------

Result<DurableState> PartitionFabric::export_durable_state() const {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const FabricState& state = impl_->state;
  DurableState durable;
  durable.format_version = APF_PERSISTENCE_FORMAT_VERSION;
  durable.instance_id = state.instance_id;
  durable.state_generation = state.state_generation;
  durable.coordinator_epoch = state.coordinator_epoch;
  durable.policy_generation = state.policy_generation;
  durable.next_identity = state.ids.raw();
  durable.saved_at_ms = impl_->now();
  durable.policy = state.policy;
  for (const auto& entry : state.profiles) {
    durable.profiles.push_back(entry.second);
  }
  for (const auto& entry : state.accelerators) {
    durable.accelerators.push_back(entry.second);
    const auto key = state.stable_keys.find(entry.first);
    if (key != state.stable_keys.end()) {
      durable.accelerator_keys.emplace_back(entry.second.id, key->second);
    }
    const auto ledger = state.ledgers.find(entry.first);
    if (ledger != state.ledgers.end()) {
      durable.ledgers.emplace_back(entry.second.id, ledger->second);
    }
  }
  for (const auto& entry : state.partitions) {
    durable.partitions.push_back(entry.second);
  }
  for (const auto& entry : state.reservations) {
    durable.reservations.push_back(entry.second);
  }
  for (const auto& entry : state.attempts) {
    durable.attempts.push_back(entry.second);
  }
  for (const auto& entry : state.assignments) {
    durable.assignments.push_back(entry.second);
  }
  for (const auto& entry : state.workers) {
    durable.workers.push_back(entry.second);
  }
  return durable;
}

Result<ReconciliationReport> PartitionFabric::import_durable_state(const DurableState& durable) {
  std::lock_guard<std::mutex> lock(impl_->mutex);
  const std::uint64_t now = impl_->now();

  // Structural validation before anything is applied: duplicate identities,
  // impossible totals, broken parent relationships and generation regressions
  // are rejected without partially applying the state.
  std::map<std::uint64_t, bool> accelerator_ids;
  for (const AcceleratorRecord& record : durable.accelerators) {
    if (!record.id.valid()) {
      return make_error(ErrorCode::PersistenceCorruption, "durable accelerator has no identity");
    }
    if (accelerator_ids.count(record.id.value()) != 0) {
      return make_error(ErrorCode::PersistenceCorruption, "duplicate accelerator identity",
                        record.id.str());
    }
    accelerator_ids[record.id.value()] = true;
  }
  std::set<std::uint64_t> partition_ids;
  for (const PartitionRecord& record : durable.partitions) {
    if (!record.id.valid()) {
      return make_error(ErrorCode::PersistenceCorruption, "durable partition has no identity");
    }
    if (!partition_ids.insert(record.id.value()).second) {
      return make_error(ErrorCode::PersistenceCorruption, "duplicate partition identity",
                        record.id.str());
    }
    if (accelerator_ids.count(record.accelerator.value()) == 0) {
      return make_error(ErrorCode::PersistenceCorruption,
                        "durable partition references an unknown accelerator", record.id.str());
    }
    const Status valid = record.validate();
    if (!valid.ok()) {
      return make_error(ErrorCode::PersistenceCorruption, to_string(valid.error()),
                        record.id.str());
    }
  }
  for (const auto& entry : durable.ledgers) {
    if (accelerator_ids.count(entry.first.value()) == 0) {
      return make_error(ErrorCode::PersistenceCorruption,
                        "durable ledger references an unknown accelerator", entry.first.str());
    }
    const Status valid = entry.second.validate();
    if (!valid.ok()) {
      return make_error(ErrorCode::PersistenceCorruption, to_string(valid.error()),
                        entry.first.str());
    }
  }

  // The whole import works on a copy that replaces the live state only when
  // every step succeeded.
  FabricState state = impl_->state;
  if (durable.state_generation < state.state_generation) {
    return make_error(ErrorCode::GenerationRegression,
                      "durable state generation is behind the live instance",
                      std::to_string(durable.state_generation.value()));
  }

  state.profiles.clear();
  state.accelerators.clear();
  state.ledgers.clear();
  state.stable_keys.clear();
  state.key_index.clear();
  state.partitions.clear();
  state.plans.clear();
  state.reservations.clear();
  state.attempts.clear();
  state.assignments.clear();
  state.workers.clear();
  state.accelerator_owner.clear();
  state.policy = durable.policy;
  state.policy_generation =
      durable.policy_generation.known() ? durable.policy_generation : PolicyGeneration::first();
  state.policy.generation = state.policy_generation;
  for (const PartitionProfile& profile : durable.profiles) {
    state.profiles[profile.id.value()] = profile;
  }
  std::uint64_t highest_identity = 0;
  std::uint64_t highest_evidence = state.evidence_generation.value();
  for (const AcceleratorRecord& record : durable.accelerators) {
    AcceleratorRecord restored = record;
    // Persisted dynamic evidence never becomes current merely because it
    // survived a restart.
    restored.evidence.observed = false;
    restored.evidence.ttl_ms = 0;
    restored.health.stamp.observed = false;
    restored.capability.evidence.observed = false;
    restored.capability.evidence.ttl_ms = 0;
    highest_identity = std::max(highest_identity, record.id.value());
    state.accelerators[restored.id.value()] = restored;
    note_layout_change(state, restored.id);
  }
  for (const auto& entry : durable.accelerator_keys) {
    state.stable_keys[entry.first.value()] = entry.second;
    state.key_index[entry.second] = entry.first;
  }
  for (const auto& entry : durable.ledgers) {
    state.ledgers[entry.first.value()] = entry.second;
  }
  if (durable.coordinator_epoch > state.coordinator_epoch) {
    state.coordinator_epoch = durable.coordinator_epoch;
  }
  const Result<StateGeneration> next_generation = durable.state_generation.next();
  if (!next_generation.ok()) {
    return next_generation.error();
  }
  state.state_generation = next_generation.value();

  ReconciliationReport report;
  for (const PartitionRecord& record : durable.partitions) {
    PartitionRecord restored = record;
    highest_identity = std::max(highest_identity, record.id.value());
    highest_evidence = std::max(highest_evidence, record.evidence.generation.value());
    // One partition generation occupies a logical partition identity, and
    // anything that had live physical authority must be revalidated. A partition
    // that was only reserved never reached the device; its reservation below
    // gives its capacity back.
    if (requires_revalidation_after_restart(restored.state) &&
        restored.state != PartitionState::Reserved &&
        restored.state != PartitionState::Unpartitioned) {
      // The assignments a drain was waiting for do not survive the restart, so
      // neither does the progress that counts them.
      restored.drain = DrainProgress{};
      if (restored.state != PartitionState::RevalidationRequired) {
        restored.state = PartitionState::RevalidationRequired;
        restored.last_transition_at_ms = now;
        restored.last_transition_reason = "conservative revalidation after restart";
        report.revalidation_required = true;
        add_finding(report, ReconciliationFindingKind::GenerationUncorrelatable,
                    ReconciliationSeverity::Attention, restored.accelerator, restored.id,
                    restored.generation, restored.state, restored.native_identity.native_id,
                    "durable partition requires fresh physical evidence before it is "
                    "authoritative");
      }
    }
    state.partitions[restored.id.value()] = restored;
  }
  for (const PartitionAttempt& attempt : durable.attempts) {
    PartitionAttempt restored = attempt;
    highest_identity = std::max(highest_identity, attempt.id.value());
    if (!attempt_settled(restored.state)) {
      restored.state = AttemptState::OutcomeUnknown;
      restored.settled_at_ms = now;
      restored.detail = "restart invalidated in-flight attempt authority; reconciliation required";
      report.reconciliation_required = true;
      add_finding(report, ReconciliationFindingKind::GenerationUncorrelatable,
                  ReconciliationSeverity::Critical, restored.accelerator, PartitionId{},
                  PartitionGeneration{}, PartitionState::RevalidationRequired, {},
                  "in-flight physical attempt classified as outcome unknown after restart");
    }
    state.attempts[restored.id.value()] = restored;
  }
  for (const PartitionReservation& reservation : durable.reservations) {
    highest_identity = std::max(highest_identity, reservation.id.value());
    PartitionReservation& restored = state.reservations[reservation.id.value()];
    restored = reservation;
    if (reservation_is_terminal(restored.lifecycle)) {
      continue;
    }
    // Capacity goes back only when no attempt can have used it.
    const Status fenced = fence_reservation_locked(
        state, restored, "restart invalidated live reservation authority", now);
    if (!fenced.ok()) {
      return make_error(ErrorCode::PersistenceCorruption,
                        "durable reservation cannot release capacity",
                        to_string(fenced.error()));
    }
    report.reconciliation_required = true;
  }
  for (auto& entry : state.partitions) {
    PartitionRecord& record = entry.second;
    if (record.state == PartitionState::Reserved) {
      // No live reservation named it: it stays held until it is decided.
      record.state = PartitionState::RevalidationRequired;
      record.last_transition_at_ms = now;
      record.last_transition_reason = "conservative revalidation after restart";
      report.revalidation_required = true;
    }
  }
  for (const PartitionAssignment& assignment : durable.assignments) {
    highest_identity = std::max(highest_identity, assignment.id.value());
    // Every partition that hosted work has just been sent to revalidation, so
    // no assignment has current partition authority behind it.
    report.reconciliation_required = true;
    add_finding(report, ReconciliationFindingKind::AssignmentOrphaned,
                ReconciliationSeverity::Critical, assignment.accelerator, assignment.partition,
                assignment.partition_generation, PartitionState::RevalidationRequired, {},
                "assignment dropped because its partition authority is not current after "
                "restart");
  }
  for (const WorkerRecord& worker : durable.workers) {
    WorkerRecord restored = worker;
    restored.alive = false;
    restored.fenced = true;
    restored.fence_reason = "process incarnation does not survive a restart";
    restored.fenced_at_ms = now;
    if (worker.id.value() != UINT64_MAX) {
      highest_identity = std::max(highest_identity, worker.id.value());
    }
    state.fenced_boots[restored.id.value()].insert(restored.boot.value());
    state.workers[restored.id.value()] = restored;
  }
  state.evidence_generation = EvidenceGeneration::from_value(highest_evidence);
  // An identity that is in use is never handed out again, whatever the counter
  // says.
  const Status floor = state.ids.restore_floor(
      std::max(durable.next_identity,
               highest_identity == UINT64_MAX ? highest_identity : highest_identity + 1));
  if (!floor.ok()) {
    return floor.error();
  }
  const Result<ReconciliationId> report_id = state.ids.allocate<ReconciliationId>();
  if (report_id.ok()) {
    report.id = report_id.value();
  }
  finish_report(state, report);
  bump_state_generation(state);
  record_event(state, ExplanationCode::RevalidationRequired, state.instance_id,
               "durable state imported: dynamic authority requires revalidation");
  impl_->replace_state(std::move(state));
  return report;
}

Status PartitionFabric::save(PersistenceStore& store) {
  // One save at a time: a slower writer must not replace a newer state with the
  // older one it exported.
  std::lock_guard<std::mutex> save_lock(impl_->save_mutex);
  Result<DurableState> durable = export_durable_state();
  if (!durable.ok()) {
    return durable.error();
  }
  return store.save(durable.value(), impl_->state.limits);
}

Status PartitionFabric::load(PersistenceStore& store) {
  const Limits limits = impl_->state.limits;
  Result<DurableState> durable = store.load(limits);
  if (!durable.ok()) {
    if (durable.error().code == ErrorCode::NotFound) {
      return success();
    }
    return durable.error();
  }
  Result<ReconciliationReport> report = import_durable_state(durable.value());
  if (!report.ok()) {
    return report.error();
  }
  return success();
}

}  // namespace apf
