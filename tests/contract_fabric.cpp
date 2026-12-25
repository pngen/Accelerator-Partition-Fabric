#include "support/fabric_fixture.hpp"
#include "support/test_framework.hpp"

#include "apf/persistence.hpp"
#include "apf/process.hpp"

#include <functional>
#include <set>
#include <string>
#include <utility>
#include <vector>

using namespace apf;
using apftest::Fixture;
using apftest::FixtureOptions;
using apftest::make_fixture;

namespace {

/// Passes everything on to the synthetic device model and lets a test act at
/// the exact points between the physical call and the runtime's next step.
class InterposedBackend final : public AcceleratorBackend {
 public:
  explicit InterposedBackend(std::shared_ptr<SyntheticBackend> inner) : inner_(std::move(inner)) {}

  std::function<void(PartitionMutationRequest&)> before_create;
  std::function<Result<BackendMutationResult>(Result<BackendMutationResult>)> after_mutation;
  std::function<Result<BackendLayout>(Result<BackendLayout>)> after_query;

  std::string name() const override { return inner_->name(); }
  Result<std::vector<BackendAccelerator>> discover() override { return inner_->discover(); }
  Result<BackendLayout> query_layout(std::string_view key) override {
    Result<BackendLayout> layout = inner_->query_layout(key);
    return after_query ? after_query(std::move(layout)) : layout;
  }
  Result<BackendMutationResult> create_partitions(const PartitionMutationRequest& request) override {
    PartitionMutationRequest forwarded = request;
    if (before_create) {
      before_create(forwarded);
    }
    return settle(inner_->create_partitions(forwarded));
  }
  Result<BackendMutationResult> destroy_partitions(
      const PartitionMutationRequest& request) override {
    return settle(inner_->destroy_partitions(request));
  }
  Result<BackendMutationResult> reconfigure_layout(
      const PartitionMutationRequest& request) override {
    return settle(inner_->reconfigure_layout(request));
  }
  Result<bool> validate_partition(std::string_view key, std::string_view native_id) override {
    return inner_->validate_partition(key, native_id);
  }

 private:
  Result<BackendMutationResult> settle(Result<BackendMutationResult> result) {
    return after_mutation ? after_mutation(std::move(result)) : result;
  }

  std::shared_ptr<SyntheticBackend> inner_;
};

std::uint64_t memory_in(const Fixture& fixture, CapacityBucket bucket) {
  const Result<CapacityLedger> ledger = fixture.fabric->ledger(fixture.accelerator);
  return ledger.ok() ? ledger.value().bucket(bucket).get(ResourceDimension::MemoryBytes) : 0;
}

PartitionRecord record_of(const Fixture& fixture, const PartitionId& id) {
  const Result<PartitionRecord> record = fixture.fabric->partition(id);
  REQUIRE(record.ok());
  return record.value();
}

PartitionId created_partition(Fixture& fixture, const std::string& profile) {
  const Result<MutationOutcome> created = fixture.create(profile, 1);
  REQUIRE(created.ok());
  REQUIRE(created.value().committed);
  REQUIRE(created.value().partitions.size() == 1);
  return created.value().partitions.front();
}

PartitionReservation reserved(Fixture& fixture, const std::string& profile,
                              std::uint32_t count = 1) {
  const Result<PartitionPlan> plan = fixture.plan(profile, count);
  REQUIRE(plan.ok());
  const Result<PartitionReservation> reservation = fixture.fabric->reserve(plan.value().id);
  REQUIRE(reservation.ok());
  return reservation.value();
}

BackendAccelerator discovered_device(Fixture& fixture) {
  const Result<std::vector<BackendAccelerator>> devices = fixture.backend->discover();
  REQUIRE(devices.ok());
  REQUIRE(!devices.value().empty());
  return devices.value().front();
}

BackendLayout observed_layout(Fixture& fixture) {
  const Result<BackendLayout> layout = fixture.backend->query_layout(fixture.key);
  REQUIRE(layout.ok());
  return layout.value();
}

WorkloadRequirement workload(const std::string& id, bool exclusive = false) {
  WorkloadRequirement requirement;
  requirement.workload_id = id;
  requirement.minimum_resources = *make_resource_vector({{ResourceDimension::MemoryBytes, gib(1)}});
  requirement.exclusive = exclusive;
  return requirement;
}

/// A runtime with its own bounds over a device model it does not share.
std::unique_ptr<Fixture> bounded_fixture(const Limits& limits) {
  std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  FabricOptions options;
  options.limits = limits;
  options.clock = fixture->clock;
  options.local_backend = fixture->backend;
  fixture->fabric = std::make_unique<PartitionFabric>(options);
  std::vector<AcceleratorId> discovered;
  REQUIRE(fixture->fabric->discover(*fixture->backend, &discovered).ok());
  REQUIRE(discovered.size() == 1);
  fixture->accelerator = discovered.front();
  return fixture;
}

std::vector<PlannedPartition> target_layout(const Fixture& fixture, const std::string& name,
                                            std::uint32_t count) {
  const std::shared_ptr<const FabricSnapshot> snapshot = fixture.fabric->snapshot();
  const PartitionProfile* profile = snapshot->find_profile(fixture.profile(name));
  REQUIRE(profile != nullptr);
  std::vector<PlannedPartition> desired;
  for (std::uint32_t ordinal = 0; ordinal < count; ++ordinal) {
    PlannedPartition planned;
    planned.profile = profile->id;
    planned.profile_generation = profile->generation;
    planned.resources = profile->resources;
    planned.ordinal = ordinal;
    planned.vendor_native_profile = profile->vendor_native;
    desired.push_back(planned);
  }
  return desired;
}

PartitionPlan reconfiguration(Fixture& fixture, const std::vector<PlannedPartition>& desired) {
  PartitionRequest context;
  context.profile = desired.front().profile;
  context.count = static_cast<std::uint32_t>(desired.size());
  context.allow_destructive_reconfiguration = true;
  const Result<PartitionPlan> plan =
      fixture.fabric->plan_reconfiguration(fixture.accelerator, desired, context);
  REQUIRE(plan.ok());
  return plan.value();
}

std::unique_ptr<Fixture> destructive_fixture() {
  FixtureOptions options;
  options.allow_destructive_reconfiguration = true;
  std::unique_ptr<Fixture> fixture = make_fixture(options);
  REQUIRE(fixture != nullptr);
  return fixture;
}

Status round_trip(const PartitionFabric& fabric) {
  const Result<DurableState> durable = fabric.export_durable_state();
  if (!durable.ok()) {
    return durable.error();
  }
  const Result<std::vector<std::uint8_t>> bytes =
      PersistenceStore::encode(durable.value(), fabric.limits());
  if (!bytes.ok()) {
    return bytes.error();
  }
  const Result<DurableState> decoded =
      PersistenceStore::decode(bytes.value().data(), bytes.value().size(), fabric.limits());
  return decoded.ok() ? success() : Status(decoded.error());
}

}  // namespace

// ---------------------------------------------------------------------------
// Verified physical identity
// ---------------------------------------------------------------------------

APF_TEST(contract_equal_partitions_created_one_after_another_are_told_apart) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionId first = created_partition(*fixture, "synthetic-2g");
  const PartitionId second = created_partition(*fixture, "synthetic-2g");
  const std::string first_native = record_of(*fixture, first).native_identity.native_id;
  const std::string second_native = record_of(*fixture, second).native_identity.native_id;
  CHECK(!first_native.empty());
  CHECK(first_native != second_native);
  // Destroying the second one must leave the first one on the device.
  const Result<MutationOutcome> destroyed = fixture->fabric->destroy_partition(second);
  REQUIRE(destroyed.ok());
  CHECK(destroyed.value().committed);
  const BackendLayout layout = observed_layout(*fixture);
  REQUIRE(layout.partitions.size() == 1);
  CHECK_EQ(layout.partitions.front().native_id, first_native);
}

APF_TEST(contract_a_partial_creation_is_never_committed) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  InterposedBackend backend(fixture->backend);
  backend.before_create = [](PartitionMutationRequest& request) { request.desired.resize(1); };
  const PartitionReservation reservation = reserved(*fixture, "synthetic-2g", 2);
  const Result<MutationOutcome> outcome = fixture->fabric->execute(reservation.id, &backend);
  REQUIRE(outcome.ok());
  CHECK(!outcome.value().committed);
  CHECK(outcome.value().outcome_unknown);
  CHECK_EQ(fixture->count_state(PartitionState::Active), static_cast<std::size_t>(0));
  CHECK_OK(fixture->fabric->verify_accounting());
}

APF_TEST(contract_an_ambiguous_creation_is_not_explained_by_its_neighbour) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionId neighbour = created_partition(*fixture, "synthetic-2g");
  fixture->backend->set_fault("error_create", true);
  const PartitionReservation reservation = reserved(*fixture, "synthetic-2g");
  const Result<MutationOutcome> outcome = fixture->fabric->execute(reservation.id);
  REQUIRE(outcome.ok());
  REQUIRE(outcome.value().outcome_unknown);
  fixture->backend->set_fault("error_create", false);
  CHECK_OK(fixture->fabric->reconcile_with_backend(*fixture->backend, fixture->key));
  CHECK_EQ(record_of(*fixture, neighbour).state, PartitionState::Active);
  CHECK_EQ(fixture->count_state(PartitionState::Active), static_cast<std::size_t>(1));
  CHECK_EQ(memory_in(*fixture, CapacityBucket::Active), gib(8));
  CHECK_EQ(fixture->free_memory(), gib(24));
}

APF_TEST(contract_a_late_result_for_a_reset_device_is_not_published) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionReservation reservation = reserved(*fixture, "synthetic-2g");
  const Result<PartitionAttempt> attempt =
      fixture->fabric->register_attempt(reservation.id, AttemptKind::CreatePartition);
  REQUIRE(attempt.ok());
  CHECK_OK(fixture->backend->external_create(fixture->key, "synthetic-2g", nullptr));
  const BackendLayout before_reset = observed_layout(*fixture);
  CHECK_OK(fixture->backend->reset_device(fixture->key));
  CHECK_OK(fixture->fabric->discover(*fixture->backend));
  BackendMutationResult result;
  result.accepted = true;
  const Result<MutationOutcome> outcome =
      fixture->fabric->apply_mutation_result(attempt.value().id, result, &before_reset);
  REQUIRE(outcome.ok());
  CHECK(!outcome.value().committed);
  CHECK_EQ(fixture->count_state(PartitionState::Active), static_cast<std::size_t>(0));
}

// ---------------------------------------------------------------------------
// Plans and reservations
// ---------------------------------------------------------------------------

APF_TEST(contract_a_device_accepts_partitions_after_a_destruction) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionId first = created_partition(*fixture, "synthetic-2g");
  const Result<MutationOutcome> destroyed = fixture->fabric->destroy_partition(first);
  REQUIRE(destroyed.ok());
  REQUIRE(destroyed.value().committed);
  const Result<MutationOutcome> again = fixture->create("synthetic-2g", 1);
  CHECK_OK(again);
  CHECK(again.ok() && again.value().committed);
}

APF_TEST(contract_one_plan_authorises_one_reservation) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const Result<PartitionPlan> plan = fixture->plan("synthetic-2g", 1);
  REQUIRE(plan.ok());
  CHECK_OK(fixture->fabric->reserve(plan.value().id));
  CHECK_ERR(fixture->fabric->reserve(plan.value().id), ErrorCode::StalePlan);
  CHECK_EQ(fixture->free_memory(), gib(24));
  // The same request is planned anew instead of returning the consumed plan.
  const Result<PartitionPlan> next = fixture->plan("synthetic-2g", 1);
  REQUIRE(next.ok());
  CHECK(next.value().id != plan.value().id);
}

APF_TEST(contract_a_plan_ends_with_its_coordinator_epoch) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const Result<PartitionPlan> plan = fixture->plan("synthetic-2g", 1);
  REQUIRE(plan.ok());
  CHECK_OK(fixture->fabric->advance_coordinator_epoch());
  CHECK_ERR(fixture->fabric->reserve(plan.value().id), ErrorCode::StaleCoordinatorEpoch);
}

APF_TEST(contract_a_reservation_survives_a_layout_refresh) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionReservation reservation = reserved(*fixture, "synthetic-2g");
  CHECK_OK(fixture->fabric->refresh_layout(*fixture->backend, fixture->key));
  const Result<MutationOutcome> outcome = fixture->fabric->execute(reservation.id);
  CHECK_OK(outcome);
  CHECK(outcome.ok() && outcome.value().committed);
}

APF_TEST(contract_an_unchanged_device_can_be_discovered_again) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionReservation reservation = reserved(*fixture, "synthetic-2g");
  const Result<AcceleratorRecord> before = fixture->fabric->accelerator(fixture->accelerator);
  fixture->manual_clock->advance(100);
  CHECK_OK(fixture->fabric->discover(*fixture->backend));
  const Result<AcceleratorRecord> after = fixture->fabric->accelerator(fixture->accelerator);
  REQUIRE(before.ok() && after.ok());
  CHECK_EQ(before.value().capability.generation.value(), after.value().capability.generation.value());
  CHECK_OK(fixture->fabric->execute(reservation.id));
}

APF_TEST(contract_a_capability_change_gives_reserved_capacity_back) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  (void)reserved(*fixture, "synthetic-2g");
  CHECK_EQ(fixture->free_memory(), gib(24));
  SyntheticProfileSpec small;
  small.name = "synthetic-1g";
  small.vendor_native = "synthetic-1g";
  small.resources = *make_resource_vector({{ResourceDimension::ComputeShare, kShareScale / 7},
                                           {ResourceDimension::MemoryBytes, gib(4)}});
  CHECK_OK(fixture->backend->mutate_capability(fixture->key, {small}, 7, true, ""));
  CHECK_OK(fixture->fabric->discover(*fixture->backend));
  CHECK_EQ(fixture->free_memory(), gib(32));
  CHECK_EQ(memory_in(*fixture, CapacityBucket::Reserved), gib(0));
}

APF_TEST(contract_an_expired_reservation_gives_its_capacity_back) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionReservation reservation = reserved(*fixture, "synthetic-3g");
  fixture->manual_clock->advance(60'000);
  CHECK_OK(fixture->fabric->discover(*fixture->backend));
  CHECK_OK(fixture->plan("synthetic-7g", 1));
  CHECK_EQ(fixture->free_memory(), gib(32));
  const Result<PartitionReservation> after = fixture->fabric->reservation(reservation.id);
  REQUIRE(after.ok());
  CHECK_EQ(after.value().lifecycle, ReservationLifecycle::Expired);
}

APF_TEST(contract_a_delegated_mutation_is_revalidated) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionReservation reservation = reserved(*fixture, "synthetic-2g");
  CHECK_OK(fixture->fabric->set_policy(fixture->fabric->policy()));
  CHECK_ERR(fixture->fabric->register_attempt(reservation.id, AttemptKind::CreatePartition),
            ErrorCode::PolicyChanged);
  CHECK_EQ(fixture->free_memory(), gib(32));
}

APF_TEST(contract_a_fence_waits_for_an_attempt_in_flight) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionReservation reservation = reserved(*fixture, "synthetic-2g");
  CHECK_OK(fixture->fabric->register_attempt(reservation.id, AttemptKind::CreatePartition));
  CHECK_ERR(fixture->fabric->fence_reservation(reservation.id, "operator"),
            ErrorCode::ReconciliationRequired);
}

APF_TEST(contract_an_occupied_partition_is_not_destroyed_by_an_older_reservation) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionId partition = created_partition(*fixture, "synthetic-2g");
  const Result<PartitionReservation> destruction =
      fixture->fabric->create_destruction_reservation(partition);
  REQUIRE(destruction.ok());
  const Result<AdmissionDecision> admitted = fixture->fabric->admit(workload("late"));
  REQUIRE(admitted.ok());
  REQUIRE(admitted.value().admitted());
  CHECK_ERR(fixture->fabric->register_attempt(destruction.value().id, AttemptKind::DestroyPartition),
            ErrorCode::DrainRequired);
  CHECK_EQ(record_of(*fixture, partition).state, PartitionState::Active);
}

// ---------------------------------------------------------------------------
// Bounds do not wear out
// ---------------------------------------------------------------------------

APF_TEST(contract_rejected_plans_do_not_use_up_the_plan_registry) {
  Limits limits;
  limits.max_pending_plans = 4;
  const std::unique_ptr<Fixture> fixture = bounded_fixture(limits);
  for (std::uint32_t round = 0; round < 12; ++round) {
    CHECK_OK(fixture->plan("synthetic-1g", 20 + round));
  }
  CHECK_OK(fixture->create("synthetic-1g", 1));
}

APF_TEST(contract_settled_work_does_not_use_up_the_registries) {
  Limits limits;
  limits.max_pending_plans = 4;
  limits.max_attempt_history = 4;
  limits.max_pending_attempts = 2;
  limits.max_reservations = 4;
  limits.max_active_reservations = 2;
  limits.max_partitions = 6;
  limits.max_partitions_per_accelerator = 4;
  const std::unique_ptr<Fixture> fixture = bounded_fixture(limits);
  for (int round = 0; round < 20; ++round) {
    const Result<MutationOutcome> created = fixture->create("synthetic-2g", 1);
    REQUIRE(created.ok());
    REQUIRE(created.value().committed);
    const Result<MutationOutcome> destroyed =
        fixture->fabric->destroy_partition(created.value().partitions.front());
    REQUIRE(destroyed.ok());
    REQUIRE(destroyed.value().committed);
    CHECK_OK(round_trip(*fixture->fabric));
  }
  CHECK_EQ(fixture->free_memory(), gib(32));
}

APF_TEST(contract_fenced_workers_do_not_use_up_the_worker_registry) {
  Limits limits;
  limits.max_workers = 2;
  const std::unique_ptr<Fixture> fixture = bounded_fixture(limits);
  for (std::uint64_t index = 1; index <= 6; ++index) {
    WorkerRecord worker;
    worker.id = WorkerId::from_value(100 + index);
    worker.boot = WorkerBootId::derive(index);
    CHECK_OK(fixture->fabric->note_worker(worker));
    CHECK_OK(fixture->fabric->fence_worker(worker.id, worker.boot, "gone"));
  }
}

APF_TEST(contract_a_fenced_worker_incarnation_never_returns) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  WorkerRecord first;
  first.id = WorkerId::from_value(41);
  first.boot = WorkerBootId::derive(1);
  CHECK_OK(fixture->fabric->note_worker(first));
  CHECK_OK(fixture->fabric->fence_worker(first.id, first.boot, "connection lost"));
  CHECK_ERR(fixture->fabric->note_worker_seen(first.id, first.boot, 1), ErrorCode::Fenced);
  CHECK_ERR(fixture->fabric->note_worker(first), ErrorCode::Fenced);
  WorkerRecord second = first;
  second.boot = WorkerBootId::derive(2);
  CHECK_OK(fixture->fabric->note_worker(second));
  // The superseded incarnation must not take its successor's place either.
  CHECK_ERR(fixture->fabric->note_worker(first), ErrorCode::Fenced);
  const WorkerRecord* current = fixture->fabric->snapshot()->find_worker(first.id);
  REQUIRE(current != nullptr);
  CHECK_EQ(current->boot, second.boot);
  CHECK(!current->fenced);
}

// ---------------------------------------------------------------------------
// Registration
// ---------------------------------------------------------------------------

APF_TEST(contract_new_physical_totals_keep_what_partitions_hold) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  (void)created_partition(*fixture, "synthetic-2g");
  BackendAccelerator device = discovered_device(*fixture);
  CHECK_OK(device.physical_totals.set(ResourceDimension::MemoryBytes, gib(40)));
  CHECK_OK(fixture->fabric->register_backend_accelerator(device));
  CHECK_EQ(memory_in(*fixture, CapacityBucket::Active), gib(8));
  CHECK_EQ(fixture->free_memory(), gib(32));
  // Less than the partitions hold cannot be true for this incarnation.
  CHECK_OK(device.physical_totals.set(ResourceDimension::MemoryBytes, gib(4)));
  CHECK_ERR(fixture->fabric->register_backend_accelerator(device),
            ErrorCode::InsufficientCapacity);
  CHECK_EQ(memory_in(*fixture, CapacityBucket::Active), gib(8));
}

APF_TEST(contract_a_refused_registration_leaves_no_trace) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  BackendAccelerator device = discovered_device(*fixture);
  device.stable_key = "second-device";
  const std::string name = device.profiles.front().name;
  device.profiles.front().name.clear();
  CHECK(!fixture->fabric->register_backend_accelerator(device).ok());
  CHECK_ERR(fixture->fabric->accelerator_for_key("second-device"), ErrorCode::NotFound);
  device.profiles.front().name = name;
  const Result<AcceleratorId> registered = fixture->fabric->register_backend_accelerator(device);
  REQUIRE(registered.ok());
  const Result<AcceleratorRecord> record = fixture->fabric->accelerator(registered.value());
  REQUIRE(record.ok());
  CHECK_EQ(record.value().id, registered.value());
}

APF_TEST(contract_an_identity_chosen_by_the_caller_is_not_handed_out_again) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const Result<AcceleratorRecord> known = fixture->fabric->accelerator(fixture->accelerator);
  REQUIRE(known.ok());
  AcceleratorRecord explicit_record = known.value();
  const Result<WorkerId> latest = fixture->fabric->allocate_worker_id();
  REQUIRE(latest.ok());
  explicit_record.id = AcceleratorId::from_value(latest.value().value() + 1);
  explicit_record.capability.accelerator = explicit_record.id;
  explicit_record.identifiers.model = "registered by hand";
  CHECK_OK(fixture->fabric->register_accelerator(explicit_record));
  BackendAccelerator device = discovered_device(*fixture);
  device.stable_key = "third-device";
  const Result<AcceleratorId> registered = fixture->fabric->register_backend_accelerator(device);
  REQUIRE(registered.ok());
  CHECK(registered.value() != explicit_record.id);
  const Result<AcceleratorRecord> kept = fixture->fabric->accelerator(explicit_record.id);
  REQUIRE(kept.ok());
  CHECK_EQ(kept.value().identifiers.model, std::string("registered by hand"));
}

APF_TEST(contract_one_profile_identity_has_one_geometry) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  SyntheticBackend other(fixture->clock);
  CHECK_OK(other.add_device(make_default_synthetic_device("larger", 64, true)));
  const Result<std::vector<BackendAccelerator>> devices = other.discover();
  REQUIRE(devices.ok());
  // The larger device publishes the same profile identities with twice the
  // memory: accepting them would change what plans on the first device count.
  CHECK_ERR(fixture->fabric->register_backend_accelerator(devices.value().front()),
            ErrorCode::AlreadyExists);
  CHECK_OK(fixture->create("synthetic-2g", 1));
  CHECK_EQ(memory_in(*fixture, CapacityBucket::Active), gib(8));
}

APF_TEST(contract_a_mirrored_profile_exclusion_is_recorded_once) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const std::shared_ptr<const FabricSnapshot> snapshot = fixture->fabric->snapshot();
  PartitionProfile profile = *snapshot->find_profile(fixture->profile("synthetic-1g"));
  const PartitionProfileId excluded = fixture->profile("synthetic-2g");
  profile.id = PartitionProfileId::from_value(77);
  profile.name = "exclusive";
  profile.mutually_exclusive_with = {excluded};
  for (int round = 0; round < 3; ++round) {
    CHECK_OK(fixture->fabric->register_profile(profile));
  }
  CHECK_OK(round_trip(*fixture->fabric));
}

// ---------------------------------------------------------------------------
// Policy is enforced
// ---------------------------------------------------------------------------

APF_TEST(contract_policy_bounds_the_mutations_of_one_plan) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const Result<PartitionPlan> five = fixture->plan("synthetic-1g", 5);
  REQUIRE(five.ok());
  CHECK_EQ(five.value().outcome, PlanOutcome::PolicyRejected);
  const Result<PartitionPlan> four = fixture->plan("synthetic-1g", 4);
  REQUIRE(four.ok());
  CHECK_EQ(four.value().outcome, PlanOutcome::FeasibleNow);
}

APF_TEST(contract_policy_isolation_is_required_of_every_partition) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  (void)created_partition(*fixture, "synthetic-2g");
  PlanningPolicy policy = fixture->fabric->policy();
  policy.minimum_isolation.required.add(IsolationProperty::TenantIsolation);
  CHECK_OK(fixture->fabric->set_policy(policy));
  const Result<PartitionPlan> plan = fixture->plan("synthetic-2g", 1);
  REQUIRE(plan.ok());
  CHECK_EQ(plan.value().outcome, PlanOutcome::IsolationUnsatisfied);
  const Result<AdmissionDecision> decision = fixture->fabric->admit(workload("tenant"));
  REQUIRE(decision.ok());
  CHECK_EQ(decision.value().outcome, AdmissionOutcome::RejectedIsolation);
}

APF_TEST(contract_policy_bounds_the_age_of_evidence) {
  FixtureOptions options;
  options.evidence_ttl_ms = 3'600'000;
  options.max_evidence_age_ms = 1'000;
  const std::unique_ptr<Fixture> fixture = make_fixture(options);
  REQUIRE(fixture != nullptr);
  fixture->manual_clock->advance(5'000);
  const Result<PartitionPlan> plan = fixture->plan("synthetic-2g", 1);
  REQUIRE(plan.ok());
  CHECK_EQ(plan.value().outcome, PlanOutcome::StaleEvidence);
}

APF_TEST(contract_policy_bounds_the_downtime_of_a_reconfiguration) {
  FixtureOptions options;
  options.allow_destructive_reconfiguration = true;
  options.customize = [](SyntheticDeviceSpec& spec) { spec.reconfiguration_downtime_ms = 9'000; };
  const std::unique_ptr<Fixture> fixture = make_fixture(options);
  REQUIRE(fixture != nullptr);
  PlanningPolicy policy = fixture->fabric->policy();
  policy.max_reconfiguration_downtime_ms = 5'000;
  CHECK_OK(fixture->fabric->set_policy(policy));
  const PartitionPlan plan =
      reconfiguration(*fixture, target_layout(*fixture, "synthetic-2g", 1));
  CHECK_EQ(plan.outcome, PlanOutcome::PolicyRejected);
}

APF_TEST(contract_a_request_keeps_its_minimum_and_its_health_requirement) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  PartitionRequest request;
  request.profile = fixture->profile("synthetic-1g");
  request.minimum_resources =
      *make_resource_vector({{ResourceDimension::MemoryBytes, gib(16)}});
  const Result<PartitionPlan> too_small = fixture->fabric->plan(request);
  REQUIRE(too_small.ok());
  CHECK(!too_small.value().feasible());
  HealthEvidence health;
  health.state = HealthState::Degraded;
  CHECK_OK(fixture->fabric->update_health(fixture->accelerator, health));
  const Result<PartitionPlan> degraded = fixture->plan("synthetic-1g", 1);
  REQUIRE(degraded.ok());
  CHECK_EQ(degraded.value().outcome, PlanOutcome::PolicyRejected);
}

APF_TEST(contract_a_plan_names_the_candidate_it_chose) {
  FixtureOptions options;
  options.extra_devices.push_back(make_default_synthetic_device("synthetic-1", 32, true));
  const std::unique_ptr<Fixture> fixture = make_fixture(options);
  REQUIRE(fixture != nullptr);
  const AcceleratorId second = fixture->fabric->accelerator_ids().back();
  PartitionRequest request;
  request.profile = fixture->profile("synthetic-2g");
  request.selector.allowed = {second};
  const Result<PartitionPlan> pinned = fixture->fabric->plan(request);
  REQUIRE(pinned.ok());
  const Result<PartitionReservation> reservation = fixture->fabric->reserve(pinned.value().id);
  REQUIRE(reservation.ok());
  CHECK_OK(fixture->fabric->execute(reservation.value().id));
  // The device that already hosts the profile wins without a tie.
  const Result<PartitionPlan> plan = fixture->plan("synthetic-2g", 1);
  REQUIRE(plan.ok());
  REQUIRE(plan.value().chosen() != nullptr);
  CHECK_EQ(plan.value().chosen()->accelerator, plan.value().binding.accelerator);
  CHECK_EQ(plan.value().binding.accelerator, second);
  CHECK(!plan.value().explanation.contains(ExplanationCode::TieBreak));
}

// ---------------------------------------------------------------------------
// Admission
// ---------------------------------------------------------------------------

APF_TEST(contract_an_exclusive_assignment_excludes_later_ones) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionId partition = created_partition(*fixture, "synthetic-2g");
  const Result<AdmissionDecision> owner = fixture->fabric->admit(workload("owner", true));
  REQUIRE(owner.ok());
  REQUIRE(owner.value().admitted());
  const Result<AdmissionDecision> second = fixture->fabric->admit(workload("second"));
  REQUIRE(second.ok());
  CHECK_EQ(second.value().outcome, AdmissionOutcome::RejectedExclusiveConflict);
  // The direct binding path has to respect the same rule.
  const Result<PartitionAssignment> held =
      fixture->fabric->assignment(owner.value().assignment);
  REQUIRE(held.ok());
  PartitionAssignment direct = held.value();
  direct.id = PartitionAssignmentId::from_value(held.value().id.value() + 1);
  direct.exclusive = false;
  CHECK(!fixture->fabric->bind_assignment(direct).ok());
  CHECK_EQ(fixture->fabric->assignments_of(partition).size(), static_cast<std::size_t>(1));
}

APF_TEST(contract_a_bound_assignment_is_not_overwritten) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  (void)created_partition(*fixture, "synthetic-2g");
  const Result<AdmissionDecision> first = fixture->fabric->admit(workload("first"));
  REQUIRE(first.ok());
  const Result<PartitionAssignment> held = fixture->fabric->assignment(first.value().assignment);
  REQUIRE(held.ok());
  PartitionAssignment replacement = held.value();
  replacement.workload_id = "replacement";
  CHECK_ERR(fixture->fabric->bind_assignment(replacement), ErrorCode::AlreadyExists);
  const Result<PartitionAssignment> after = fixture->fabric->assignment(first.value().assignment);
  REQUIRE(after.ok());
  CHECK_EQ(after.value().workload_id, std::string("first"));
}

// ---------------------------------------------------------------------------
// Closing
// ---------------------------------------------------------------------------

APF_TEST(contract_closing_keeps_capacity_of_an_unknown_outcome) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  fixture->backend->set_fault("error_create", true);
  const PartitionReservation unknown = reserved(*fixture, "synthetic-2g");
  const Result<MutationOutcome> outcome = fixture->fabric->execute(unknown.id);
  REQUIRE(outcome.ok());
  REQUIRE(outcome.value().outcome_unknown);
  (void)reserved(*fixture, "synthetic-2g");
  CHECK_OK(fixture->fabric->close());
  // Only the reservation that never reached the device was given back.
  CHECK_EQ(memory_in(*fixture, CapacityBucket::Reserved), gib(8));
  CHECK_EQ(fixture->free_memory(), gib(24));
}

APF_TEST(contract_closing_does_not_retire_a_partition_that_may_exist) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionReservation reservation = reserved(*fixture, "synthetic-2g");
  CHECK_OK(fixture->fabric->register_attempt(reservation.id, AttemptKind::CreatePartition));
  CHECK_OK(fixture->fabric->close());
  CHECK_EQ(record_of(*fixture, reservation.partitions.front()).state,
           PartitionState::RevalidationRequired);
  CHECK_EQ(memory_in(*fixture, CapacityBucket::Reserved), gib(8));
}

// ---------------------------------------------------------------------------
// Destructive reconfiguration
// ---------------------------------------------------------------------------

APF_TEST(contract_a_refused_reconfiguration_changes_nothing) {
  const std::unique_ptr<Fixture> fixture = destructive_fixture();
  const PartitionId partition = created_partition(*fixture, "synthetic-1g");
  const PartitionPlan plan =
      reconfiguration(*fixture, target_layout(*fixture, "synthetic-3g", 2));
  fixture->backend->set_fault("fail_reconfigure", true);
  const Result<MutationOutcome> outcome = fixture->fabric->execute_reconfiguration(plan.id);
  REQUIRE(outcome.ok());
  CHECK_EQ(outcome.value().state, AttemptState::Failed);
  CHECK_EQ(record_of(*fixture, partition).state, PartitionState::Active);
  CHECK_EQ(memory_in(*fixture, CapacityBucket::Reserved), gib(0));
  CHECK_EQ(memory_in(*fixture, CapacityBucket::Active), gib(4));
  CHECK_EQ(fixture->free_memory(), gib(28));
}

APF_TEST(contract_an_unanswered_reconfiguration_is_accounted_after_reconciliation) {
  const std::unique_ptr<Fixture> fixture = destructive_fixture();
  const PartitionId partition = created_partition(*fixture, "synthetic-1g");
  const PartitionPlan plan =
      reconfiguration(*fixture, target_layout(*fixture, "synthetic-3g", 2));
  InterposedBackend backend(fixture->backend);
  backend.after_mutation = [](Result<BackendMutationResult>) {
    return Result<BackendMutationResult>(make_error(ErrorCode::BackendFailure, "answer lost"));
  };
  const Result<MutationOutcome> outcome =
      fixture->fabric->execute_reconfiguration(plan.id, &backend);
  REQUIRE(outcome.ok());
  REQUIRE(outcome.value().outcome_unknown);
  CHECK_OK(fixture->fabric->reconcile_with_backend(*fixture->backend, fixture->key));
  CHECK_EQ(record_of(*fixture, partition).state, PartitionState::Retired);
  CHECK_EQ(fixture->count_state(PartitionState::Active), static_cast<std::size_t>(2));
  CHECK_EQ(memory_in(*fixture, CapacityBucket::Active), gib(32));
  CHECK_EQ(memory_in(*fixture, CapacityBucket::Reserved), gib(0));
  CHECK_EQ(fixture->free_memory(), gib(0));
}

APF_TEST(contract_a_target_layout_owns_what_its_profiles_own) {
  const std::unique_ptr<Fixture> fixture = destructive_fixture();
  std::vector<PlannedPartition> desired = target_layout(*fixture, "synthetic-2g", 1);
  desired.front().resources = ResourceVector{};
  const PartitionPlan plan = reconfiguration(*fixture, desired);
  const Result<MutationOutcome> outcome = fixture->fabric->execute_reconfiguration(plan.id);
  REQUIRE(outcome.ok());
  CHECK(outcome.value().committed);
  CHECK_EQ(memory_in(*fixture, CapacityBucket::Active), gib(8));
  CHECK_OK(round_trip(*fixture->fabric));
}

// ---------------------------------------------------------------------------
// Reconciliation
// ---------------------------------------------------------------------------

APF_TEST(contract_a_failed_destruction_does_not_free_a_partition_that_exists) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionId partition = created_partition(*fixture, "synthetic-2g");
  fixture->backend->set_fault("error_destroy", true);
  const Result<MutationOutcome> outcome = fixture->fabric->destroy_partition(partition);
  REQUIRE(outcome.ok());
  REQUIRE(outcome.value().outcome_unknown);
  fixture->backend->set_fault("error_destroy", false);
  CHECK_OK(fixture->fabric->reconcile_with_backend(*fixture->backend, fixture->key));
  CHECK_EQ(fixture->free_memory(), gib(24));
  CHECK(!record_of(*fixture, partition).native_identity.native_id.empty());
  // The operator can still finish what the backend did not.
  const Result<MutationOutcome> retried = fixture->fabric->destroy_partition(partition);
  REQUIRE(retried.ok());
  CHECK(retried.value().committed);
  CHECK_EQ(fixture->free_memory(), gib(32));
}

APF_TEST(contract_an_observation_only_speaks_for_its_own_device) {
  FixtureOptions options;
  options.extra_devices.push_back(make_default_synthetic_device("synthetic-1", 32, true));
  const std::unique_ptr<Fixture> fixture = make_fixture(options);
  REQUIRE(fixture != nullptr);
  const PartitionId partition = created_partition(*fixture, "synthetic-2g");
  const Result<BackendLayout> other = fixture->backend->query_layout("synthetic-1");
  REQUIRE(other.ok());
  CHECK_ERR(fixture->fabric->reconcile(fixture->accelerator, other.value()),
            ErrorCode::InvalidArgument);
  CHECK_EQ(record_of(*fixture, partition).state, PartitionState::Active);
}

APF_TEST(contract_an_older_observation_does_not_retire_a_newer_partition) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  InterposedBackend backend(fixture->backend);
  bool raced = false;
  PartitionId partition{};
  backend.after_query = [&](Result<BackendLayout> layout) {
    if (!raced) {
      // A complete creation commits between the answer and its use.
      raced = true;
      partition = created_partition(*fixture, "synthetic-2g");
    }
    return layout;
  };
  CHECK_OK(fixture->fabric->reconcile_with_backend(backend, fixture->key));
  CHECK(raced);
  CHECK_EQ(record_of(*fixture, partition).state, PartitionState::Active);
  CHECK_EQ(fixture->free_memory(), gib(24));
}

APF_TEST(contract_a_partition_being_created_is_not_recorded_twice) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  InterposedBackend backend(fixture->backend);
  backend.after_mutation = [&](Result<BackendMutationResult> result) {
    // The partition exists on the device but its attempt is not settled yet.
    CHECK_OK(fixture->fabric->reconcile_with_backend(*fixture->backend, fixture->key));
    return result;
  };
  const PartitionReservation reservation = reserved(*fixture, "synthetic-2g");
  const Result<MutationOutcome> outcome = fixture->fabric->execute(reservation.id, &backend);
  REQUIRE(outcome.ok());
  CHECK(outcome.value().committed);
  CHECK_EQ(fixture->fabric->snapshot()->partitions.size(), static_cast<std::size_t>(1));
  CHECK_EQ(fixture->free_memory(), gib(24));
}

APF_TEST(contract_a_device_reset_ends_the_authority_of_partitions_that_remain) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionId partition = created_partition(*fixture, "synthetic-2g");
  const Result<AcceleratorRecord> before = fixture->fabric->accelerator(fixture->accelerator);
  REQUIRE(before.ok());
  // The same partition is still there, on a new incarnation of the device.
  BackendLayout layout = observed_layout(*fixture);
  layout.boot_id = AcceleratorBootId::derive(4711);
  const Result<ReconciliationReport> report =
      fixture->fabric->reconcile(fixture->accelerator, layout);
  REQUIRE(report.ok());
  CHECK(report.value().device_generation_changed);
  CHECK_EQ(record_of(*fixture, partition).state, PartitionState::RevalidationRequired);
  BackendAccelerator device = discovered_device(*fixture);
  device.boot_id = layout.boot_id;
  CHECK_OK(fixture->fabric->register_backend_accelerator(device));
  const Result<AcceleratorRecord> after = fixture->fabric->accelerator(fixture->accelerator);
  REQUIRE(after.ok());
  // Capability generations move on; they never start over.
  CHECK(after.value().capability.generation > before.value().capability.generation);
  // The partition was observed on the current incarnation, so it can be
  // removed from it.
  CHECK_OK(fixture->fabric->create_destruction_reservation(partition));
}

APF_TEST(contract_a_partition_without_a_known_profile_is_recorded) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  CHECK_OK(fixture->backend->external_create(fixture->key, "synthetic-1g", nullptr));
  BackendLayout layout = observed_layout(*fixture);
  layout.partitions.front().profile = PartitionProfileId{};
  CHECK_OK(fixture->fabric->reconcile(fixture->accelerator, layout));
  CHECK_EQ(fixture->free_memory(), gib(28));
  CHECK_OK(round_trip(*fixture->fabric));
}

// ---------------------------------------------------------------------------
// Durable state
// ---------------------------------------------------------------------------

APF_TEST(contract_reserved_capacity_returns_after_a_restart) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  (void)reserved(*fixture, "synthetic-2g");
  const Result<DurableState> durable = fixture->fabric->export_durable_state();
  REQUIRE(durable.ok());
  PartitionFabric restarted(FabricOptions{});
  CHECK_OK(restarted.import_durable_state(durable.value()));
  const Result<CapacityLedger> ledger = restarted.ledger(fixture->accelerator);
  REQUIRE(ledger.ok());
  CHECK_EQ(ledger.value().bucket(CapacityBucket::Free).get(ResourceDimension::MemoryBytes),
           gib(32));
}

APF_TEST(contract_a_drain_in_progress_survives_repeated_restarts) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionId partition = created_partition(*fixture, "synthetic-2g");
  const Result<AdmissionDecision> admitted = fixture->fabric->admit(workload("busy"));
  REQUIRE(admitted.ok() && admitted.value().admitted());
  CHECK_OK(fixture->fabric->begin_drain(partition, "maintenance"));
  CHECK_OK(round_trip(*fixture->fabric));
  const Result<DurableState> durable = fixture->fabric->export_durable_state();
  REQUIRE(durable.ok());
  PartitionFabric restarted(FabricOptions{});
  CHECK_OK(restarted.import_durable_state(durable.value()));
  CHECK_OK(round_trip(restarted));
  // The same holds when the device goes away under a drain.
  CHECK_OK(fixture->backend->set_device_present(fixture->key, false));
  CHECK_OK(fixture->fabric->reconcile(fixture->accelerator, observed_layout(*fixture)));
  CHECK_OK(round_trip(*fixture->fabric));
}

APF_TEST(contract_a_refused_import_leaves_the_live_state_alone) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  Result<DurableState> durable = fixture->fabric->export_durable_state();
  REQUIRE(durable.ok());
  for (int index = 0; index < 8; ++index) {
    CHECK_OK(fixture->fabric->allocate_worker_id());
  }
  (void)created_partition(*fixture, "synthetic-2g");
  durable.value().state_generation = StateGeneration::from_value(1'000'000);
  CHECK(!fixture->fabric->import_durable_state(durable.value()).ok());
  CHECK_EQ(fixture->fabric->accelerator_ids().size(), static_cast<std::size_t>(1));
  CHECK_EQ(fixture->fabric->snapshot()->partitions.size(), static_cast<std::size_t>(1));
}

APF_TEST(contract_a_long_reason_does_not_block_every_save) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  const PartitionReservation reservation = reserved(*fixture, "synthetic-2g");
  CHECK_OK(fixture->fabric->release_reservation(reservation.id, std::string(5'000, 'r')));
  CHECK_OK(round_trip(*fixture->fabric));
}

APF_TEST(contract_a_long_device_key_can_be_read_back) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  BackendAccelerator device = discovered_device(*fixture);
  device.stable_key = std::string(400, 'k');
  CHECK_OK(fixture->fabric->register_backend_accelerator(device));
  CHECK_OK(round_trip(*fixture->fabric));
}

APF_TEST(contract_a_state_may_be_larger_than_a_protocol_frame) {
  Limits limits;
  limits.max_frame_bytes = 4'096;
  const std::unique_ptr<Fixture> fixture = bounded_fixture(limits);
  CHECK_OK(fixture->create("synthetic-1g", 4));
  CHECK_OK(round_trip(*fixture->fabric));
}

APF_TEST(contract_a_state_that_cannot_be_read_is_not_a_missing_one) {
  const Result<std::string> directory = make_temp_directory("apf-unreadable");
  REQUIRE(directory.ok());
  const std::string path = join_path(directory.value(), "fabric.state");
  // A directory in its place exists but cannot be read as a file.
  CHECK_OK(ensure_directory(path));
  PersistenceStore store;
  CHECK_OK(store.set_path(path));
  PartitionFabric fabric(FabricOptions{});
  CHECK(!fabric.load(store).ok());
  CHECK_OK(remove_directory_recursive(directory.value()));
  // One that is really absent still starts fresh.
  CHECK_OK(fabric.load(store));
}

APF_TEST(contract_a_malformed_device_model_changes_nothing) {
  const std::unique_ptr<Fixture> fixture = make_fixture();
  REQUIRE(fixture != nullptr);
  (void)created_partition(*fixture, "synthetic-2g");
  const Result<std::string> model = fixture->backend->export_state();
  REQUIRE(model.ok());
  const std::string truncated = model.value().substr(0, model.value().size() - 3);
  CHECK(!fixture->backend->import_state(truncated).ok());
  const BackendLayout layout = observed_layout(*fixture);
  REQUIRE(layout.partitions.size() == 1);
  CHECK_EQ(layout.partitions.front().native_id, fixture->key + "#1");
  CHECK_EQ(layout.partitions.front().resources.get(ResourceDimension::MemoryBytes), gib(8));
  CHECK(!layout.partitions.front().isolation.empty());
}
