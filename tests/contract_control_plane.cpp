#include "support/fabric_fixture.hpp"
#include "support/test_framework.hpp"

#include "apf/client.hpp"
#include "apf/coordinator.hpp"
#include "apf/persistence.hpp"
#include "apf/process.hpp"
#include "apf/worker.hpp"

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace apf;

namespace {

struct TempDirectory {
  TempDirectory() {
    const Result<std::string> created = make_temp_directory("apf-control");
    REQUIRE(created.ok());
    path = created.value();
  }
  ~TempDirectory() { (void)remove_directory_recursive(path); }
  TempDirectory(const TempDirectory&) = delete;
  TempDirectory& operator=(const TempDirectory&) = delete;
  std::string file(const std::string& name) const { return join_path(path, name); }
  std::string path;
};

CoordinatorOptions coordinator_options(const std::string& state_path = {}) {
  CoordinatorOptions options;
  options.listen.host = "127.0.0.1";
  options.listen.port = 0;
  options.fabric.instance_id = "contract";
  options.state_path = state_path;
  options.persist = !state_path.empty();
  return options;
}

std::unique_ptr<PartitionCoordinator> started(const CoordinatorOptions& options) {
  Result<std::unique_ptr<PartitionCoordinator>> created = PartitionCoordinator::create(options);
  REQUIRE(created.ok());
  REQUIRE(created.value()->start().ok());
  return std::move(created.value());
}

/// A worker incarnation serving on a thread of this process.
class ServingWorker {
 public:
  explicit ServingWorker(const Endpoint& coordinator, const std::string& key = "device-a")
      : backend(std::make_shared<SyntheticBackend>(make_system_clock())) {
    REQUIRE(backend->add_device(make_default_synthetic_device(key, 32, true)).ok());
    WorkerOptions options;
    options.coordinator = coordinator;
    options.backend = backend;
    Result<std::unique_ptr<PartitionWorker>> created = PartitionWorker::create(options);
    REQUIRE(created.ok());
    worker = std::move(created.value());
    REQUIRE(worker->start().ok());
    thread_ = std::thread([this]() { (void)worker->serve_forever(); });
  }
  ~ServingWorker() {
    (void)worker->stop();
    thread_.join();
  }
  ServingWorker(const ServingWorker&) = delete;
  ServingWorker& operator=(const ServingWorker&) = delete;

  std::shared_ptr<SyntheticBackend> backend;
  std::unique_ptr<PartitionWorker> worker;

 private:
  std::thread thread_;
};

PartitionRequest request_for(PartitionCoordinator& coordinator, const std::string& name) {
  PartitionRequest request;
  for (const PartitionProfile& profile : coordinator.fabric().snapshot()->profiles) {
    if (profile.name == name) {
      request.profile = profile.id;
    }
  }
  REQUIRE(request.profile.valid());
  return request;
}

std::uint64_t free_memory(PartitionCoordinator& coordinator) {
  const std::vector<AcceleratorId> ids = coordinator.fabric().accelerator_ids();
  REQUIRE(ids.size() == 1);
  const Result<CapacityLedger> ledger = coordinator.fabric().ledger(ids.front());
  REQUIRE(ledger.ok());
  return ledger.value().bucket(CapacityBucket::Free).get(ResourceDimension::MemoryBytes);
}

PartitionId created_remotely(PartitionCoordinator& coordinator, const ServingWorker& serving,
                             const std::string& profile) {
  const Result<MutationOutcome> created =
      coordinator.create_partitions(request_for(coordinator, profile), serving.worker->id(),
                                    serving.worker->boot(), "device-a");
  REQUIRE(created.ok());
  REQUIRE(created.value().committed);
  REQUIRE(created.value().partitions.size() == 1);
  return created.value().partitions.front();
}

/// A connection that speaks the protocol without a worker behind it.
class RawPeer {
 public:
  RawPeer(const Endpoint& endpoint, const CoordinatorEpoch& epoch) : epoch_(epoch) {
    Result<TcpSocket> socket = connect_to(endpoint);
    REQUIRE(socket.ok());
    channel = std::make_unique<FramedChannel>(std::move(socket.value()), Limits{});
  }

  Status send(MessageType type, std::vector<std::uint8_t> payload, const WorkerId& worker = {},
              const WorkerBootId& boot = {}) {
    Frame frame;
    frame.type = type;
    frame.coordinator_epoch = epoch_;
    frame.worker = worker;
    frame.worker_boot = boot;
    frame.payload = std::move(payload);
    return channel->send(frame);
  }

  /// Registers an incarnation without devices and returns whether it was
  /// admitted.
  bool register_as(const WorkerId& worker, const WorkerBootId& boot) {
    RegisterWorkerMessage message;
    message.worker.id = worker;
    message.worker.boot = boot;
    message.worker.backend = "synthetic";
    if (!send(MessageType::RegisterWorker, pack_payload(message, Limits{}), worker, boot).ok()) {
      return false;
    }
    const Result<Frame> reply = channel->receive();
    if (!reply.ok() || reply.value().type != MessageType::RegisterAck) {
      return false;
    }
    const Result<RegisterAckMessage> ack = unpack_payload<RegisterAckMessage>(
        reply.value().payload.data(), reply.value().payload.size(), Limits{});
    return ack.ok() && ack.value().accepted;
  }

  std::unique_ptr<FramedChannel> channel;

 private:
  CoordinatorEpoch epoch_;
};

template <class Predicate>
bool eventually(Predicate predicate) {
  for (int poll = 0; poll < 4'000; ++poll) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  return false;
}

}  // namespace

// ---------------------------------------------------------------------------
// Delegated mutation
// ---------------------------------------------------------------------------

APF_TEST(control_a_partition_is_destroyed_through_its_worker) {
  const std::unique_ptr<PartitionCoordinator> coordinator = started(coordinator_options());
  {
    ServingWorker serving(coordinator->endpoint());
    const PartitionId partition = created_remotely(*coordinator, serving, "synthetic-2g");
    const Result<MutationOutcome> destroyed = coordinator->destroy_partition(partition);
    CHECK_OK(destroyed);
    CHECK(destroyed.ok() && destroyed.value().committed);
    CHECK_EQ(free_memory(*coordinator), gib(32));
  }
  CHECK_OK(coordinator->stop());
}

APF_TEST(control_a_failed_backend_call_is_not_reported_as_a_refusal) {
  const std::unique_ptr<PartitionCoordinator> coordinator = started(coordinator_options());
  {
    ServingWorker serving(coordinator->endpoint());
    serving.backend->set_fault("error_create", true);
    const Result<MutationOutcome> outcome = coordinator->create_partitions(
        request_for(*coordinator, "synthetic-2g"), serving.worker->id(), serving.worker->boot(),
        "device-a");
    REQUIRE(outcome.ok());
    CHECK(outcome.value().outcome_unknown);
    CHECK_EQ(outcome.value().state, AttemptState::OutcomeUnknown);
    // Until reconciliation the capacity may be in use.
    CHECK_EQ(free_memory(*coordinator), gib(24));
  }
  CHECK_OK(coordinator->stop());
}

APF_TEST(control_a_result_counts_only_from_the_worker_that_owes_it) {
  const std::unique_ptr<PartitionCoordinator> coordinator = started(coordinator_options());
  const Limits limits{};
  const WorkerId id = WorkerId::from_value(500);
  const WorkerBootId boot = WorkerBootId::derive(500);
  SyntheticBackend device(make_system_clock());
  CHECK_OK(device.add_device(make_default_synthetic_device("device-a", 32, true)));

  RawPeer owner(coordinator->endpoint(), coordinator->epoch());
  REQUIRE(owner.register_as(id, boot));
  const Result<std::vector<BackendAccelerator>> devices = device.discover();
  const Result<BackendLayout> layout = device.query_layout("device-a");
  REQUIRE(devices.ok() && layout.ok());
  CHECK_OK(coordinator->publish_evidence(id, boot, devices.value(), {layout.value()}));

  Result<MutationOutcome> outcome = make_error(ErrorCode::Internal, "not finished");
  std::thread caller([&]() {
    outcome = coordinator->create_partitions(request_for(*coordinator, "synthetic-2g"), id, boot,
                                             "device-a");
  });
  const Result<Frame> dispatched = owner.channel->receive();
  bool answered = false;
  if (dispatched.ok() && dispatched.value().type == MessageType::MutationRequest) {
    const Result<MutationRequestMessage> request = unpack_payload<MutationRequestMessage>(
        dispatched.value().payload.data(), dispatched.value().payload.size(), limits);
    if (request.ok()) {
      // Another connection claims the identity in the frame it sends.
      MutationResultMessage forged;
      forged.attempt = request.value().attempt;
      forged.idempotency_token = request.value().request.idempotency_token;
      forged.result.accepted = false;
      forged.result.detail = "forged";
      RawPeer stranger(coordinator->endpoint(), coordinator->epoch());
      CHECK_OK(stranger.send(MessageType::MutationResult, pack_payload(forged, limits), id, boot));
      // Its answer is an error, and the coordinator closes the connection.
      const Result<Frame> refusal = stranger.channel->receive();
      CHECK(refusal.ok() && refusal.value().type == MessageType::ErrorResponse);

      Result<BackendMutationResult> applied = device.create_partitions(request.value().request);
      MutationResultMessage genuine = forged;
      if (applied.ok()) {
        genuine.result = applied.value();
      }
      answered =
          owner.send(MessageType::MutationResult, pack_payload(genuine, limits), id, boot).ok();
    }
  }
  if (!answered) {
    owner.channel->close();
  }
  caller.join();
  CHECK(answered);
  REQUIRE(outcome.ok());
  CHECK(outcome.value().committed);
  owner.channel->close();
  CHECK_OK(coordinator->stop());
}

// ---------------------------------------------------------------------------
// Admission of worker incarnations
// ---------------------------------------------------------------------------

APF_TEST(control_a_connected_incarnation_is_admitted_once) {
  const std::unique_ptr<PartitionCoordinator> coordinator = started(coordinator_options());
  const WorkerId id = WorkerId::from_value(600);
  const WorkerBootId boot = WorkerBootId::derive(600);
  RawPeer first(coordinator->endpoint(), coordinator->epoch());
  REQUIRE(first.register_as(id, boot));
  {
    RawPeer second(coordinator->endpoint(), coordinator->epoch());
    CHECK(!second.register_as(id, boot));
    second.channel->close();
  }
  // The refused connection was never bound to the incarnation, so its end
  // leaves the live one alone.
  const Result<WorkerRecord> record = coordinator->worker(id);
  REQUIRE(record.ok());
  CHECK(!record.value().fenced);
  CHECK_OK(coordinator->stop());
}

APF_TEST(control_a_replaced_incarnation_loses_its_connection) {
  const std::unique_ptr<PartitionCoordinator> coordinator = started(coordinator_options());
  const WorkerId id = WorkerId::from_value(700);
  RawPeer old_peer(coordinator->endpoint(), coordinator->epoch());
  REQUIRE(old_peer.register_as(id, WorkerBootId::derive(1)));
  RawPeer new_peer(coordinator->endpoint(), coordinator->epoch());
  REQUIRE(new_peer.register_as(id, WorkerBootId::derive(2)));
  // Without the replacement the read below would wait for ever.
  const Result<Frame> end = old_peer.channel->receive();
  CHECK(!end.ok());
  CHECK(!coordinator->is_worker_live(id, WorkerBootId::derive(1)));
  CHECK(coordinator->is_worker_live(id, WorkerBootId::derive(2)));
  const Result<WorkerRecord> record = coordinator->worker(id);
  REQUIRE(record.ok());
  CHECK_EQ(record.value().boot, WorkerBootId::derive(2));
  CHECK(!record.value().fenced);
  CHECK_OK(coordinator->stop());
}

// ---------------------------------------------------------------------------
// Durable authority
// ---------------------------------------------------------------------------

APF_TEST(control_an_epoch_is_durable_before_it_is_used) {
  TempDirectory directory;
  const std::string state = directory.file("fabric.state");
  const std::unique_ptr<PartitionCoordinator> first = started(coordinator_options(state));
  const CoordinatorEpoch first_epoch = first->epoch();
  // The first coordinator is still running, as if it had been cut off without
  // any chance to save; a second one starts from what is on the disk.
  const std::unique_ptr<PartitionCoordinator> second = started(coordinator_options(state));
  CHECK(second->epoch() > first_epoch);
  CHECK_OK(second->stop());
  CHECK_OK(first->stop());
}

APF_TEST(control_every_administrative_change_is_saved) {
  TempDirectory directory;
  const std::string state = directory.file("fabric.state");
  const std::unique_ptr<PartitionCoordinator> coordinator = started(coordinator_options(state));
  {
    ServingWorker serving(coordinator->endpoint());
    const PartitionId partition = created_remotely(*coordinator, serving, "synthetic-2g");
    const Result<std::unique_ptr<CoordinatorClient>> client =
        CoordinatorClient::connect(coordinator->endpoint());
    REQUIRE(client.ok());
    const Result<CommandResponseMessage> drained = client.value()->drain(partition, "maintenance");
    REQUIRE(drained.ok());
    CHECK(drained.value().accepted);
    PersistenceStore store;
    CHECK_OK(store.set_path(state));
    const Result<DurableState> durable = store.load(Limits{});
    REQUIRE(durable.ok());
    REQUIRE(durable.value().partitions.size() == 1);
    CHECK_EQ(durable.value().partitions.front().state, PartitionState::Draining);
  }
  CHECK_OK(coordinator->stop());
}

APF_TEST(control_a_change_that_cannot_be_saved_is_not_reported_as_done) {
  TempDirectory directory;
  const std::string state = directory.file("fabric.state");
  const std::unique_ptr<PartitionCoordinator> coordinator = started(coordinator_options(state));
  {
    ServingWorker serving(coordinator->endpoint());
    const PartitionId partition = created_remotely(*coordinator, serving, "synthetic-2g");
    // From here on the temporary file of a save cannot be created.
    CHECK_OK(ensure_directory(state + ".tmp"));
    const Result<std::unique_ptr<CoordinatorClient>> client =
        CoordinatorClient::connect(coordinator->endpoint());
    REQUIRE(client.ok());
    const Result<CommandResponseMessage> drained = client.value()->drain(partition, "maintenance");
    REQUIRE(drained.ok());
    CHECK(!drained.value().accepted);
  }
  // A shutdown that loses the state is not a clean one either.
  CHECK(!coordinator->stop().ok());
}

// ---------------------------------------------------------------------------
// Protocol and transport
// ---------------------------------------------------------------------------

APF_TEST(control_a_long_reason_does_not_end_the_exchange) {
  const std::unique_ptr<PartitionCoordinator> coordinator = started(coordinator_options());
  const Result<std::unique_ptr<CoordinatorClient>> client =
      CoordinatorClient::connect(coordinator->endpoint());
  REQUIRE(client.ok());
  const Result<CommandResponseMessage> refused =
      client.value()->drain(PartitionId::from_value(9), std::string(3'000, 'x'));
  REQUIRE(refused.ok());
  CHECK_EQ(refused.value().code, ErrorCode::NotFound);
  CHECK_OK(client.value()->inspect_snapshot());
  CHECK_OK(coordinator->stop());
}

APF_TEST(control_an_inspected_device_carries_the_key_it_is_addressed_with) {
  const std::unique_ptr<PartitionCoordinator> coordinator = started(coordinator_options());
  {
    ServingWorker serving(coordinator->endpoint());
    const Result<std::unique_ptr<CoordinatorClient>> client =
        CoordinatorClient::connect(coordinator->endpoint());
    REQUIRE(client.ok());
    const Result<CommandResponseMessage> inspected = client.value()->inspect_accelerators();
    REQUIRE(inspected.ok());
    REQUIRE(inspected.value().devices.size() == 1);
    const Result<CommandResponseMessage> layout =
        client.value()->query_layout(inspected.value().devices.front().stable_key);
    REQUIRE(layout.ok());
    CHECK(layout.value().accepted);
  }
  CHECK_OK(coordinator->stop());
}

APF_TEST(control_a_connection_beyond_the_bound_is_told_why) {
  CoordinatorOptions options = coordinator_options();
  options.limits.max_workers = 1;
  const std::unique_ptr<PartitionCoordinator> coordinator = started(options);
  RawPeer served(coordinator->endpoint(), coordinator->epoch());
  REQUIRE(served.register_as(WorkerId::from_value(800), WorkerBootId::derive(800)));
  const Result<std::unique_ptr<CoordinatorClient>> refused =
      CoordinatorClient::connect(coordinator->endpoint());
  REQUIRE(refused.ok());
  CHECK_ERR(refused.value()->inspect_workers(), ErrorCode::LimitExceeded);
  CHECK_OK(coordinator->stop());
}

APF_TEST(control_a_listening_port_has_one_owner) {
  Endpoint endpoint;
  Result<TcpListener> owner = TcpListener::bind(endpoint);
  REQUIRE(owner.ok());
  const Result<TcpListener> second = TcpListener::bind(owner.value().endpoint());
  CHECK(!second.ok());
}

APF_TEST(control_a_failed_start_does_not_keep_the_port) {
  TempDirectory directory;
  const std::string state = directory.file("fabric.state");
  CHECK_OK(write_file_atomic(state, "this is not a durable state"));
  CoordinatorOptions options = coordinator_options(state);
  {
    Result<TcpListener> probe = TcpListener::bind(options.listen);
    REQUIRE(probe.ok());
    options.listen = probe.value().endpoint();
  }
  Result<std::unique_ptr<PartitionCoordinator>> coordinator = PartitionCoordinator::create(options);
  REQUIRE(coordinator.ok());
  CHECK(!coordinator.value()->start().ok());
  const Result<TcpSocket> connected = connect_to(options.listen);
  CHECK(!connected.ok());
}

APF_TEST(control_a_peer_that_does_not_read_cannot_block_the_shutdown) {
  const std::unique_ptr<PartitionCoordinator> coordinator = started(coordinator_options());
  Result<TcpSocket> socket = connect_to(coordinator->endpoint());
  REQUIRE(socket.ok());
  FramedChannel silent(std::move(socket.value()), Limits{});
  CommandRequestMessage inspect;
  inspect.kind = CommandKind::InspectSnapshot;
  Frame frame;
  frame.type = MessageType::CommandRequest;
  frame.payload = pack_payload(inspect, Limits{});
  std::atomic<std::uint64_t> sent{0};
  std::thread writer([&]() {
    // Never reads an answer, until the connection ends.
    while (silent.send(frame).ok()) {
      sent.fetch_add(1);
    }
  });
  // Both directions are full once no further request goes out.
  std::uint64_t last = 0;
  CHECK(eventually([&]() {
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    const std::uint64_t now = sent.load();
    const bool stuck = now != 0 && now == last;
    last = now;
    return stuck;
  }));
  CHECK_OK(coordinator->stop());
  silent.close();
  writer.join();
}
