#include <algorithm>
#include <array>
#include <atomic>
#include <boost/ut.hpp>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <iostream>
#include <optional>
#include <pqrs/osx/xpc.hpp>
#include <string_view>
#include <thread>
#include <type_traits>
#include <unistd.h>
#include <unordered_set>
#include <utility>
#include <vector>

using namespace std::chrono_literals;
using namespace pqrs::osx::xpc;

// Test tasks own their dispatcher registration through the public client API.
class test_dispatcher_client final : public pqrs::dispatcher::dispatcher_client {
public:
  explicit test_dispatcher_client(std::weak_ptr<pqrs::dispatcher::dispatcher> dispatcher)
      : dispatcher_client(std::move(dispatcher)) {
  }
  using dispatcher_client::detach_from_dispatcher;

  ~test_dispatcher_client() override {
    detach_from_dispatcher();
  }
};

namespace pqrs::osx::xpc::impl {
class transport_test_access final {
public:
  template <typename Options>
  static transport<Options> make(std::weak_ptr<pqrs::dispatcher::dispatcher> dispatcher,
                                 const Options& options) {
    return transport<Options>(std::move(dispatcher), options);
  }

  template <typename Options>
  static void enqueue(transport<Options>& value, dispatch_block_t block) {
    dispatch_async(value.queue_, block);
  }
  static void enqueue_throwing_notification(transport<listener_options>& value) {
    value.enqueue_notification([] {
      throw std::runtime_error("listener notification failed");
    });
  }

  static bool has_failed(const transport<listener_options>& value) {
    return value.lifecycle_->load() == transport<listener_options>::lifecycle_state::failure_pending;
  }

  template <typename Options>
  static void deliver_invalid_reply(transport<Options>& value, peer_id id) {
    dispatch_sync(value.queue_, ^{
      // The SDK exposes this constant as const, but reply handlers take xpc_object_t.
      auto event = const_cast<xpc_object_t>(static_cast<const void*>(XPC_ERROR_CONNECTION_INVALID));
      value.handle_reply(id, value.next_request_id_, event);
    });
  }
  // Call on the transport queue to simulate interruption and readiness with
  // the same peer ID, as happens when XPC reuses the connection.
  static session_id reopen_peer(transport<client_options>& value, peer_id id) {
    value.fail_peer(id, errc::connection_interrupted, transport<client_options>::peer_failure_action::interrupt);
    if (auto peer = value.peers_.find(id)) {
      value.mark_ready_for_communication(id, *peer);
      return peer->make_context(id).session;
    }
    return 0;
  }
  template <typename Options>
  static bool has_peer(transport<Options>& value, peer_id id) {
    __block bool result = false;
    dispatch_sync(value.queue_, ^{
      result = value.peers_.find(id) != nullptr;
    });
    return result;
  }
};
} // namespace pqrs::osx::xpc::impl

namespace {
template <typename T, typename... Args>
std::unique_ptr<T> make_transport(Args&&... args) {
  auto result = T::make(std::forward<Args>(args)...);
  if (!result) {
    std::abort();
  }
  return std::move(*result);
}

template <typename T>
concept has_listener_api = requires(T& value) {
  value.copy_endpoint();
  typename T::handlers;
  value.connect({.listener_started = [] {}});
  value.connect({.listener_recovery_required = [](const auto&) {}});
};

template <typename T>
concept has_client_api = requires(T& value) {
  typename T::handlers;
  value.connect({.client_recovery_required = [](const auto&) {}});
  value.connect({.connection_retry_scheduled = [](const auto&) {}});
};

static_assert(std::is_same_v<decltype(std::declval<client&>().async_send(
                                 std::declval<peer_id>(),
                                 std::declval<pqrs::not_null_shared_ptr_t<const std::vector<uint8_t>>>())),
                             submission_result>);

// Keep role-specific APIs and options unavailable on the other transport role.
static_assert(has_listener_api<listener> &&
              !has_listener_api<client>);
static_assert(has_client_api<client> &&
              !has_client_api<listener>);
static_assert(!std::is_constructible_v<listener,
                                       std::weak_ptr<pqrs::dispatcher::dispatcher>,
                                       client_options>);
static_assert(!std::is_constructible_v<client,
                                       std::weak_ptr<pqrs::dispatcher::dispatcher>,
                                       listener_options>);
static_assert(!std::is_constructible_v<listener,
                                       std::weak_ptr<pqrs::dispatcher::dispatcher>,
                                       listener_options>);
static_assert(!std::is_constructible_v<client,
                                       std::weak_ptr<pqrs::dispatcher::dispatcher>,
                                       client_options>);
static_assert(!std::is_constructible_v<impl::transport<listener_options>,
                                       std::weak_ptr<pqrs::dispatcher::dispatcher>,
                                       listener_options>);
static_assert(!std::is_constructible_v<impl::transport<client_options>,
                                       std::weak_ptr<pqrs::dispatcher::dispatcher>,
                                       client_options>);

bool wait_for(std::string_view description,
              const std::function<bool()>& predicate) {
  std::cerr << "Waiting for " << description << "...\n";

  auto deadline = std::chrono::steady_clock::now() + 5s;
  while (!predicate()) {
    if (std::chrono::steady_clock::now() >= deadline) {
      std::cerr << "Timed out waiting for " << description << ".\n";
      return false;
    }

    std::this_thread::sleep_for(10ms);
  }

  return true;
}

template <typename Listener>
object start_listener(Listener& listener) {
  auto& target = [&]() -> auto& {
    if constexpr (requires { listener.get(); }) {
      return *listener;
    } else {
      return listener;
    }
  }();
  // Wait for listener startup before handing its anonymous endpoint to a client.
  auto ready = std::make_shared<std::promise<void>>();
  auto future = ready->get_future();
  auto connection = target.connect({
      .listener_started = [ready] {
        ready->set_value();
      },
  });
  target.async_start();

  std::cerr << "Waiting for the listener to start...\n";
  if (future.wait_for(5s) != std::future_status::ready) {
    throw std::runtime_error("XPC listener failed to start");
  }

  connection.reset();

  return target.copy_endpoint();
}
} // namespace

int main() {
  using namespace boost::ut;
  auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
  auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

  "options validate common limits and client retry intervals"_test = [&] {
    // Accept the defaults, a higher payload limit, and an empty-only payload limit.
    expect(listener_options{}.validate());
    expect(client_options{}.validate());
    expect(static_cast<bool>(listener::make(dispatcher)));
    expect(static_cast<bool>(client::make(dispatcher)));

    for (auto limit : {&common_options::parameters::max_pending_send_count,
                       &common_options::parameters::max_pending_request_count,
                       &common_options::parameters::max_pending_receive_count,
                       &common_options::parameters::max_total_pending_receive_count}) {
      common_options::parameters parameters;
      parameters.*limit = 0;
      expect(!client_options(parameters).validate());
      expect(!listener_options(parameters).validate());
      expect(!client::make(dispatcher, client_options(parameters)));
      expect(!listener::make(dispatcher, listener_options(parameters)));

      parameters.*limit = 1;
      expect(client_options(parameters).validate());
      expect(listener_options(parameters).validate());
    }

    expect(!listener_options({
                                 .common_parameters = {},
                                 .listener_parameters = {
                                     .max_peer_count = 0,
                                 },
                             })
                .validate());

    expect(listener_options({
                                .max_message_size = 64 * 1024,
                            })
               .validate());

    expect(client_options({
                              .max_message_size = 64 * 1024,
                          })
               .validate());

    expect(listener_options({
                                .max_message_size = 0,
                            })
               .validate());

    expect(client_options({
                              .max_message_size = 0,
                          })
               .validate());

    // Reject nonpositive request timeouts both during validation and construction.
    auto listener = listener_options({
        .request_timeout = 0ms,
    });
    expect(!listener.validate());

    auto invalid_listener = pqrs::osx::xpc::listener::make(dispatcher, listener);
    expect(!invalid_listener);
    expect(invalid_listener.error() == make_error::invalid_options);

    expect(!client_options({
                               .request_timeout = -1ms,
                           })
                .validate());

    expect(listener_options({.request_timeout = 1h}).validate());
    expect(!client_options({.request_timeout = 1h + 1ms}).validate());

    // Reject nonpositive tick intervals so the periodic timer cannot busy-loop.
    expect(!listener_options({
                                 .tick_interval = 0ms,
                             })
                .validate());

    expect(!client_options({
                               .tick_interval = -1ms,
                           })
                .validate());

    // Accept the inclusive one-hour boundary and reject larger timer intervals.
    expect(listener_options({.tick_interval = 1h}).validate());
    expect(!client_options({.tick_interval = 1h + 1ms}).validate());

    // Validate the inclusive one-hour boundary for reconnect intervals.
    expect(client_options({
                              .common_parameters = {},
                              .client_parameters = {.reconnect_interval = 1h},
                          })
               .validate());
    expect(!client_options({
                               .common_parameters = {},
                               .client_parameters = {.reconnect_interval = 1h + 1ms},
                           })
                .validate());

    // Reject nonpositive reconnect intervals both during validation and construction.
    auto invalid_client_options = client_options({
        .common_parameters = {},
        .client_parameters = {
            .reconnect_interval = 0ms,
        },
    });
    expect(!invalid_client_options.validate());

    auto invalid_client = pqrs::osx::xpc::client::make(dispatcher, invalid_client_options);
    expect(!invalid_client);
    expect(invalid_client.error() == make_error::invalid_options);

    expect(!client_options({
                               .common_parameters = {},
                               .client_parameters = {
                                   .reconnect_interval = -1ms,
                               },
                           })
                .validate());
  };

  "client endpoint validation rejects non-endpoint objects before calling XPC"_test = [&] {
    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher);
    client_options options;
    expect(options.validate());

    options.client_parameters.endpoint = start_listener(listener);
    expect(options.validate());

    dictionary invalid_endpoint;
    options.client_parameters.endpoint = object(invalid_endpoint.get());
    expect(!options.validate());
    expect(!connection::create_client(options,
                                      nullptr)
                .get());

    expect(!pqrs::osx::xpc::client::make(dispatcher, options));
  };

  "empty connection operations are safe and report missing connection"_test = [] {
    // Exercise configuration and inspection without a native connection.
    connection empty;
    empty.set_target_queue(nullptr);
    empty.set_event_handler(^(xpc_object_t){});
    expect(empty.set_peer_code_signing_requirement("anchor apple") == EINVAL);
    expect(empty.get() == nullptr);
    expect(!empty.copy_endpoint());

    // Sending without a connection must report failure without calling XPC.
    dictionary message;
    expect(!empty.send_message(message));
    expect(!empty.send_message_with_reply({
        .message = message,
        .queue = nullptr,
        .handler = ^(xpc_object_t){},
    }));
  };

  "object and dictionary bool conversion reflects ownership"_test = [] {
    // Empty wrappers must be false; borrowing and moving must preserve valid ownership.
    object empty;
    expect(!empty);

    object null(nullptr);
    expect(!null);

    auto owned = pqrs::osx::adopt_xpc_object(xpc_dictionary_create(nullptr,
                                                                   nullptr,
                                                                   0));
    expect(static_cast<bool>(owned));

    object borrowed(owned.get());
    auto moved = std::move(owned);
    expect(!owned);
    expect(static_cast<bool>(moved));
    expect(static_cast<bool>(borrowed));

    // Moving a dictionary must leave only the destination usable.
    dictionary source;
    expect(static_cast<bool>(source));
    auto destination = std::move(source);
    expect(!source);
    expect(static_cast<bool>(destination));
  };

  "dictionary retains events and distinguishes missing or mistyped values"_test = [] {
    // Wrap a borrowed dictionary and let the original wrapper leave scope.
    auto retained = [] {
      dictionary source;
      source.set_empty_data("empty");
      source.set_data("payload",
                      std::vector<uint8_t>{1, 2, 3});
      source.set_bool("flag",
                      false);
      return dictionary::from_xpc_object(source.get());
    }();
    expect(retained.has_value()) << fatal;

    // Read valid values after the original wrapper has been destroyed.
    auto empty = retained->get_data("empty",
                                    {
                                        .max_size = 3,
                                    });
    expect(empty.has_value() &&
           empty->empty());

    auto payload = retained->get_data("payload",
                                      {
                                          .max_size = 3,
                                      });
    expect(payload.has_value()) << fatal;
    expect(*payload == std::vector<uint8_t>{1, 2, 3});
    expect(retained->get_bool("flag") == std::optional<bool>(false));

    // Distinguish absent or incorrectly typed entries from valid values.
    expect(!retained->get_bool("missing"));
    expect(!retained->get_bool("payload"));

    auto missing = retained->get_data("missing",
                                      {
                                          .max_size = 3,
                                      });
    expect(!missing &&
           missing.error() == errc::invalid_message);

    auto mistyped = retained->get_data("flag",
                                       {
                                           .max_size = 3,
                                       });
    expect(!mistyped &&
           mistyped.error() == errc::invalid_message);

    // Check unlimited reads and the inclusive payload-size boundary, including zero.
    auto unlimited = retained->get_data("payload",
                                        {});
    expect(unlimited &&
           *unlimited == std::vector<uint8_t>{1, 2, 3});

    auto oversized = retained->get_data("payload",
                                        {
                                            .max_size = 2,
                                        });
    expect(!oversized &&
           oversized.error() == errc::message_too_large);

    auto zero_limit = retained->get_data("payload",
                                         {
                                             .max_size = 0,
                                         });
    expect(!zero_limit &&
           zero_limit.error() == errc::message_too_large);

    auto empty_with_zero_limit = retained->get_data("empty",
                                                    {
                                                        .max_size = 0,
                                                    });
    expect(empty_with_zero_limit &&
           empty_with_zero_limit->empty());

    // Returned payloads must survive mutation and destruction of the dictionary.
    retained->set_data("payload",
                       std::vector<uint8_t>{9});
    expect(*payload == std::vector<uint8_t>{1, 2, 3});

    retained.reset();
    expect(*payload == std::vector<uint8_t>{1, 2, 3});
    expect(empty.has_value() &&
           empty->empty());

    // Reject null objects and XPC objects that are not dictionaries.
    expect(!dictionary::from_xpc_object(nullptr));
    expect(!dictionary::from_xpc_object(
        const_cast<void*>(static_cast<const void*>(XPC_ERROR_CONNECTION_INVALID))));
  };

  "dictionary message type access rejects missing and mistyped values"_test = [] {
    // Require a uint64 entry while accepting the full uint64 range, including zero.
    dictionary message;
    expect(!message.get_uint64("type"));

    message.set_bool("type", true);
    expect(!message.get_uint64("type"));

    message.set_uint64("type", 0);
    expect(message.get_uint64("type") == std::optional<uint64_t>(0));

    message.set_uint64("type", UINT64_MAX);
    expect(message.get_uint64("type") == std::optional<uint64_t>(UINT64_MAX));
  };

  "peer interruption invalidates the session and pending requests block retries"_test = [] {
    // Use a native connection so mark_ready_for_communication captures an
    // identity. This test exercises peer state only; no listener is started.
    peer value{connection::create_listener(listener_options{},
                                           nullptr)};
    auto now = std::chrono::steady_clock::now();
    auto session = value.get_session();
    expect(!value.make_context(1).identity.has_value());
    expect(value.mark_ready_for_communication());
    expect(!value.mark_ready_for_communication());
    auto ready_context = value.make_context(1);
    expect(ready_context.identity.has_value());
    value.add_pending_request(1,
                              {
                                  .completion = {},
                                  .deadline = now + 1s,
                                  .handshake = false,
                              });

    value.add_pending_request(2, {.completion = {}, .deadline = now + 1s, .handshake = true});
    expect(value.get_pending_application_request_count() == 1_u);
    expect(value.take_pending_request(2).has_value());
    expect(value.get_pending_application_request_count() == 1_u);

    // The first interruption replaces the session and clears the peer's
    // identity. A context copied before the transition retains its snapshot.
    expect(value.mark_connection_interrupted(now + 10ms));
    expect(ready_context.identity.has_value());
    expect(!value.make_context(1).identity.has_value());
    expect(!value.ready_for_communication());
    expect(!value.matches_session(session));
    expect(value.make_context(1).session != ready_context.session);
    auto interrupted_session = value.get_session();
    expect(!value.mark_connection_interrupted(now + 2s));
    expect(value.matches_session(interrupted_session));

    // Pending requests block handshake retries until removed, even after their deadline.
    expect(!value.can_retry_handshake(now + 10ms));
    expect(!value.has_expired_pending_request(now));
    expect(value.has_expired_pending_request(now + 1s));
    expect(value.take_pending_request(1).has_value());
    expect(!value.take_pending_request(1).has_value());
    expect(value.get_pending_application_request_count() == 0_u);

    // Once requests are removed, retry only after the interruption delay and while not ready.
    expect(!value.can_retry_handshake(now));
    expect(value.can_retry_handshake(now + 10ms));
    expect(value.mark_ready_for_communication());
    expect(value.make_context(1).identity.has_value());
    expect(!value.can_retry_handshake(now + 1s));
    expect(value.mark_connection_interrupted(now));
    expect(!value.make_context(1).identity.has_value());
    expect(!value.matches_session(interrupted_session));
  };

  "copying a handler can release the last transport owner"_test = [&] {
    struct release_on_copy final {
      std::unique_ptr<listener>& owner;
      bool& armed;

      release_on_copy(std::unique_ptr<listener>& owner, bool& armed) noexcept
          : owner(owner), armed(armed) {}

      release_on_copy(const release_on_copy& other)
          : owner(other.owner), armed(other.armed) {
        if (armed) {
          owner.reset();
        }
      }

      void operator()() const {}
    };

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher);
    bool armed = false;
    const pqrs::osx::xpc::listener::handlers callbacks{
        .listener_started = release_on_copy(listener, armed),
    };

    armed = true;
    auto subscription = listener->connect(callbacks);
    expect(listener == nullptr);
    expect(!subscription.connected());
  };

  "request replies and notifications preserve dispatcher execution"_test = [&] {
    std::atomic<peer_id> listener_peer{0}, client_peer{0};
    std::atomic<uid_t> listener_peer_euid{static_cast<uid_t>(-1)};
    std::atomic<uid_t> client_peer_euid{static_cast<uid_t>(-1)};
    std::atomic<gid_t> listener_peer_egid{static_cast<gid_t>(-1)};
    std::atomic<gid_t> client_peer_egid{static_cast<gid_t>(-1)};
    std::atomic<au_asid_t> listener_peer_audit_session_id{static_cast<au_asid_t>(-1)};
    std::atomic<au_asid_t> client_peer_audit_session_id{static_cast<au_asid_t>(-1)};
    std::atomic<pid_t> listener_peer_pid{static_cast<pid_t>(-1)};
    std::atomic<pid_t> client_peer_pid{static_cast<pid_t>(-1)};
    std::atomic<uid_t> request_peer_euid{static_cast<uid_t>(-1)};
    std::atomic<uid_t> message_peer_euid{static_cast<uid_t>(-1)};
    std::atomic<bool> on_dispatcher{false}, notified{false};
    std::atomic<int> observed_peers{0}, removed_callbacks{0};

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                             listener_options({
                                                                 .common_parameters = {},
                                                                 .listener_parameters = {},
                                                             }));
    expect(!listener->connect({}).connected());
    auto removed_connection = listener->connect({
        .session_started = [&](const auto&) {
          ++removed_callbacks;
        },
        .request_received = [&](const auto&, const auto&) {
          ++removed_callbacks;
        },
    });
    expect(removed_connection.connected());
    removed_connection.reset();

    auto observer_connection = listener->connect({
        .session_started = [&](const auto&) {
          ++observed_peers;
        },
    });
    auto listener_connection = listener->connect({
        .session_started = [&](const auto& context) {
          auto id = context.id;
          listener_peer = id;
          expect(context.identity.has_value());
          listener_peer_euid = context.identity->get_euid();
          listener_peer_egid = context.identity->get_egid();
          listener_peer_audit_session_id = context.identity->get_audit_session_id();
          listener_peer_pid = context.identity->get_pid();
          on_dispatcher = listener->dispatcher_thread();
        },
        .request_received = [&](const auto& context, auto data) {
          auto id = context.peer.id;
          auto request = context.reply;
          expect(context.peer.identity.has_value());
          request_peer_euid = context.peer.identity->get_euid();
          expect(listener->async_reply(request,
                                       data) == submission_result::accepted);
          expect(listener->async_send(id,
                                      std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{4, 3, 2, 1})) == submission_result::accepted);
        },
    });

    auto client = make_transport<pqrs::osx::xpc::client>(dispatcher,
                                                         client_options({
                                                             .common_parameters = {},
                                                             .client_parameters = {
                                                                 .endpoint = start_listener(listener),
                                                             },
                                                         }));
    auto client_connection = client->connect({
        .session_started = [&](const auto& context) {
          auto id = context.id;
          client_peer = id;
          expect(context.identity.has_value());
          client_peer_euid = context.identity->get_euid();
          client_peer_egid = context.identity->get_egid();
          client_peer_audit_session_id = context.identity->get_audit_session_id();
          client_peer_pid = context.identity->get_pid();
        },
        .message_received = [&](const auto& context, auto data) {
          expect(context.identity.has_value());
          message_peer_euid = context.identity->get_euid();
          notified = *data == std::vector<uint8_t>{4, 3, 2, 1};
        },
    });

    // Wait for the handshake and verify the notification thread.
    client->async_start();

    expect(wait_for("both peers to become ready", [&] {
      return client_peer != 0 && listener_peer != 0;
    })) << fatal;

    expect(on_dispatcher.load());
    expect(listener_peer_euid == geteuid());
    expect(client_peer_euid == geteuid());
    expect(listener_peer_egid == getegid());
    expect(client_peer_egid == getegid());
    expect(listener_peer_audit_session_id == client_peer_audit_session_id);
    expect(listener_peer_pid == getpid());
    expect(client_peer_pid == getpid());

    // Round trip a request and receive a separate notification.
    std::atomic<bool> roundtrip{false}, completed{false};
    expect(client->async_request({
               .id = client_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{1, 2, 3, 4}),
               .completion = [&](auto result) {
                 roundtrip = result &&
                             **result == std::vector<uint8_t>{1, 2, 3, 4} &&
                             client->dispatcher_thread();
                 completed = true;
               },
           }) == submission_result::accepted);

    // Verify dispatcher-thread completion and delivery of the separate notification.
    expect(wait_for("the request completion and notification", [&] {
      return completed && notified;
    }));

    expect(roundtrip.load());
    expect(request_peer_euid == geteuid());
    expect(message_peer_euid == geteuid());
    expect(observed_peers == 1);
    expect(removed_callbacks == 0);
  };

  "listener peer limit rejects excess connections without disrupting admitted peers"_test = [&] {
    std::atomic<int> listener_peers{0}, rejected_connection_retries{0};
    std::atomic<peer_id> admitted_client_peer{0}, recovered_client_peer{0};
    std::atomic<bool> replied{false};

    auto listener = make_transport<pqrs::osx::xpc::listener>(
        dispatcher,
        listener_options({
            .common_parameters = {},
            .listener_parameters = {
                .max_peer_count = 1,
            },
        }));
    auto listener_connection = listener->connect({
        .session_started = [&](const auto&) {
          ++listener_peers;
        },
        .request_received = [&](const auto& context, auto data) {
          auto token = context.reply;
          expect(listener->async_reply(token,
                                       data) == submission_result::accepted);
        },
    });

    auto endpoint = start_listener(listener);
    auto admitted_client = make_transport<pqrs::osx::xpc::client>(
        dispatcher,
        client_options({
            .common_parameters = {},
            .client_parameters = {
                .endpoint = endpoint,
            },
        }));
    auto admitted_client_connection = admitted_client->connect({
        .session_started = [&](const auto& context) {
          auto id = context.id;
          admitted_client_peer = id;
        },
    });
    admitted_client->async_start();

    expect(wait_for("the first client to be admitted", [&] {
      return listener_peers == 1 &&
             admitted_client_peer != 0;
    })) << fatal;

    auto rejected_client = make_transport<pqrs::osx::xpc::client>(
        dispatcher,
        client_options({
            .common_parameters = {
                .tick_interval = 20ms,
            },
            .client_parameters = {
                .reconnect_interval = 20ms,
                .endpoint = endpoint,
            },
        }));
    auto rejected_client_connection = rejected_client->connect({
        .connection_retry_scheduled = [&](const auto&) {
          ++rejected_connection_retries;
        },
        .session_started = [&](const auto& context) {
          auto id = context.id;
          recovered_client_peer = id;
        },
    });
    rejected_client->async_start();

    expect(wait_for("the excess connection to be rejected", [&] {
      return rejected_connection_retries != 0;
    })) << fatal;

    expect(admitted_client->async_request({
               .id = admitted_client_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{1}),
               .completion = [&](auto result) {
                 replied = result &&
                           **result == std::vector<uint8_t>{1};
               },
           }) == submission_result::accepted);

    expect(wait_for("the admitted client to remain usable", [&] {
      return replied.load();
    })) << fatal;

    expect(listener_peers == 1);

    admitted_client.reset();

    expect(wait_for("the rejected client to connect after a slot is released", [&] {
      return listener_peers == 2 &&
             recovered_client_peer != 0;
    })) << fatal;
  };

  "payload limits accept the boundary and reject larger outgoing requests"_test = [&] {
    // Both the message limit and the submission byte limit can require empty payloads.
    for (const auto& parameters : {common_options::parameters{.max_message_size = 0},
                                   common_options::parameters{.max_message_size = 4},
                                   common_options::parameters{.max_pending_send_bytes = 0}}) {
      const auto limit = std::min(parameters.max_message_size, parameters.max_pending_send_bytes);
      std::atomic<peer_id> client_peer{0};
      std::atomic<int> completions{0}, requests{0};
      std::atomic<bool> boundary_reply{false};

      auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                               listener_options(parameters));
      auto listener_request_connection = listener->connect({
          .request_received = [&](const auto& context,
                                  auto data) {
            auto token = context.reply;
            auto oversized = std::make_shared<const std::vector<uint8_t>>(limit + 1, 42);
            expect(listener->async_reply(token, oversized) == submission_result::permanent_failure);
            ++requests;
            expect(listener->async_reply(token,
                                         data) == submission_result::accepted);
          },
      });

      auto client = make_transport<pqrs::osx::xpc::client>(dispatcher,
                                                           client_options({
                                                               .common_parameters = parameters,
                                                               .client_parameters = {
                                                                   .endpoint = start_listener(listener),
                                                               },
                                                           }));
      auto client_connection = client->connect({
          .session_started = [&](const auto& context) {
            auto id = context.id;
            client_peer = id;
          },
      });

      client->async_start();

      expect(wait_for("the payload-limit client to become ready", [&] {
        return client_peer != 0;
      })) << fatal;

      // A request at the limit must round trip; one byte beyond it must be rejected locally.
      auto payload = std::make_shared<const std::vector<uint8_t>>(limit, 42);
      expect(client->async_request({
                 .id = client_peer,
                 .data = payload,
                 .completion = [&](auto result) {
                   boundary_reply = result &&
                                    **result == *payload;
                   ++completions;
                 },
             }) == submission_result::accepted);
      auto oversized = std::make_shared<const std::vector<uint8_t>>(limit + 1, 42);
      expect(client->async_send(client_peer, oversized) == submission_result::permanent_failure);
      expect(client->async_request({
                 .id = client_peer,
                 .data = oversized,
                 .completion = [&](auto) {
                   ++completions;
                 },
             }) == submission_result::permanent_failure);

      // Only the boundary-size request reaches the listener and completes.
      expect(wait_for("the boundary-size reply", [&] {
        return completions == 1;
      })) << fatal;

      expect(boundary_reply.load());
      expect(requests == 1);
    }
  };

  "an explicit larger payload limit permits a round trip"_test = [&] {
    constexpr size_t limit = 64 * 1024;
    std::atomic<peer_id> client_peer{0};
    std::atomic<bool> completed{false}, matches{false};

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                             listener_options({
                                                                 .max_message_size = limit,
                                                             }));
    auto listener_request_connection = listener->connect({
        .request_received = [&](const auto& context,
                                auto data) {
          auto token = context.reply;
          expect(listener->async_reply(token,
                                       data) == submission_result::accepted);
        },
    });

    auto client = make_transport<pqrs::osx::xpc::client>(dispatcher,
                                                         client_options({
                                                             .common_parameters = {
                                                                 .max_message_size = limit,
                                                             },
                                                             .client_parameters = {
                                                                 .endpoint = start_listener(listener),
                                                             },
                                                         }));
    auto client_connection = client->connect({
        .session_started = [&](const auto& context) {
          auto id = context.id;
          client_peer = id;
        },
    });

    client->async_start();

    expect(wait_for("the client with the larger payload limit to become ready", [&] {
      return client_peer != 0;
    })) << fatal;

    // Round trip at the configured limit, above the default 32 KiB.
    auto payload = std::make_shared<const std::vector<uint8_t>>(limit, 42);
    expect(client->async_request({
               .id = client_peer,
               .data = payload,
               .completion = [&, payload](auto result) {
                 matches = result &&
                           **result == *payload;
                 completed = true;
               },
           }) == submission_result::accepted);

    expect(wait_for("the large-payload reply", [&] {
      return completed.load();
    })) << fatal;

    expect(matches.load());
  };

  "timeout disconnects and reconnects with a new peer"_test = [&] {
    // Keep both original reply tokens unanswered and reply normally after reconnection.
    std::atomic<peer_id> client_peer{0};
    std::atomic<session_id> ready_session{0}, closed_session{0}, timeout_session{0}, pending_session{0};
    std::atomic<bool> reply_enabled{false};
    std::atomic<int> connections{0}, closed{0}, completed{0};
    std::atomic<bool> timed_out{false}, retried{false};
    std::vector<reply_token> unanswered;

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                             listener_options({
                                                                 .common_parameters = {},
                                                                 .listener_parameters = {},
                                                             }));
    auto listener_request_connection = listener->connect({
        .request_received = [&](const auto& context,
                                auto) {
          auto reply = context.reply;
          if (!reply_enabled) {
            unanswered.push_back(reply);
          } else {
            expect(listener->async_reply(reply,
                                         std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{42})) == submission_result::accepted);
          }
        },
    });

    auto client = make_transport<pqrs::osx::xpc::client>(dispatcher,
                                                         client_options({
                                                             .common_parameters = {
                                                                 .request_timeout = 100ms,
                                                                 .tick_interval = 20ms,
                                                             },
                                                             .client_parameters = {
                                                                 .reconnect_interval = 10ms,
                                                                 .endpoint = start_listener(listener),
                                                             },
                                                         }));
    auto client_connection = client->connect({
        .session_started = [&](const auto& context) {
          auto id = context.id;
          client_peer = id;
          ready_session = context.session;
          ++connections;
        },
        .session_ended = [&](const auto& context, const auto&) {
          closed_session = context.session;
          ++closed;
        },
    });

    client->async_start();

    expect(wait_for("the initial connection", [&] {
      return connections == 1;
    })) << fatal;

    // Let the first request time out and verify invalidation and reconnection with a new peer ID.
    auto original_peer = client_peer.load();
    auto original_session = ready_session.load();

    expect(client->async_request_with_context({
               .id = original_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(),
               .completion = [&](auto result, auto context) {
                 timeout_session = context.ended_session.value_or(0);
                 timed_out = !result &&
                             result.error() == make_error_code(errc::request_timeout);
                 ++completed;
               },
           }) == submission_result::accepted);

    expect(client->async_request_with_context({
               .id = original_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(),
               .completion = [&](auto result, auto context) {
                 expect(!result);
                 pending_session = context.ended_session.value_or(0);
               },
           }) == submission_result::accepted);

    expect(wait_for("the timeout completion and reconnection", [&] {
      return connections >= 2 && completed == 1 && pending_session != 0;
    }));

    expect(timed_out.load());
    expect(closed >= 1);
    expect(client_peer != original_peer);
    expect(original_session != 0_u);
    expect(closed_session.load() == original_session);
    expect(timeout_session.load() == original_session);
    expect(pending_session.load() == original_session);
    expect(ready_session.load() != original_session);
    reply_enabled = true;

    // Attempt a stale reply from the old session, then verify a new request gets only its own reply.
    listener->enqueue_to_dispatcher([&] {
      expect(listener->async_reply(unanswered.front(),
                                   std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{99})) == submission_result::permanent_failure);
    });

    expect(client->async_request_with_context({
               .id = client_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(),
               .completion = [&](auto result, auto context) {
                 retried = !context.ended_session && result &&
                           **result == std::vector<uint8_t>{42};
                 ++completed;
               },
           }) == submission_result::accepted);

    expect(wait_for("the reply after reconnection", [&] {
      return completed == 2;
    }));

    expect(retried.load());
  };

  "session-bound submissions and cancellation handle a reused peer ID"_test = [&] {
    std::atomic<peer_id> ready_peer{0};
    std::atomic<session_id> ready_session{0}, ended_session{0}, cancelled_session{0};
    std::atomic_int messages{0}, requests{0}, completions{0}, stale_completions{0};
    auto data = std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{42});
    auto service = make_transport<pqrs::osx::xpc::listener>(dispatcher);
    auto listener_subscription = service->connect({
        .message_received = [&](const auto&, const auto&) {
          ++messages;
        },
        .request_received = [&](const auto& context, auto data) {
          ++requests;
          expect(service->async_reply(context.reply, data) == submission_result::accepted);
        },
    });
    auto connection = impl::transport_test_access::make<client_options>(
        dispatcher, client_options({
                        .common_parameters = {},
                        .client_parameters = {.endpoint = start_listener(service)},
                    }));
    auto client_subscription = connection.connect({
        .session_started = [&](const auto& context) {
          ready_session = context.session;
          ready_peer = context.id;
        },
        .session_ended = [&](const auto& context, const auto& error) {
          if (error == make_error_code(errc::cancelled)) {
            cancelled_session = context.session;
          } else {
            expect(error == make_error_code(errc::connection_interrupted));
            ended_session = context.session;
          }
        },
    });
    connection.async_start();
    expect(wait_for("a ready peer", [&] {
      return ready_peer != 0;
    })) << fatal;
    const auto id = ready_peer.load();
    const auto old_session = ready_session.load();
    std::promise<void> release;
    auto released = std::make_shared<std::future<void>>(release.get_future());
    auto reopened = std::make_shared<std::promise<session_id>>();
    auto reopened_future = reopened->get_future();
    auto transport = &connection;
    impl::transport_test_access::enqueue(connection, ^{
      released->wait();
      reopened->set_value(impl::transport_test_access::reopen_peer(*transport, id));
    });
    // Submit the cancellation while the old session is still current, then
    // let the queued reconnect run before the cancellation reaches the peer.
    connection.async_cancel_peer(id, old_session);
    release.set_value();
    expect(reopened_future.wait_for(5s) == std::future_status::ready) << fatal;
    const auto new_session = reopened_future.get();
    expect(new_session != 0 && new_session != old_session);
    expect(impl::transport_test_access::has_peer(connection, id)) << fatal;
    expect(wait_for("readiness for the replacement session", [&] {
      return ready_session == new_session;
    })) << fatal;
    expect(ended_session.load() == old_session);
    expect(ready_peer.load() == id);

    expect(connection.async_send(id, data, old_session) == submission_result::session_mismatch);
    expect(connection.async_request({
                                        .id = id,
                                        .data = data,
                                        .completion = [&](auto) {
                                          ++stale_completions;
                                        },
                                    },
                                    old_session) == submission_result::session_mismatch);
    expect(connection.async_request_with_context({
                                                     .id = id,
                                                     .data = data,
                                                     .completion = [&](auto, auto) {
                                                       ++stale_completions;
                                                     },
                                                 },
                                                 old_session) == submission_result::session_mismatch);

    expect(connection.async_send(id, data, new_session) == submission_result::accepted);
    expect(connection.async_request({
                                        .id = id,
                                        .data = data,
                                        .completion = [&](auto result) {
                                          expect(result && **result == *data);
                                          ++completions;
                                        },
                                    },
                                    new_session) == submission_result::accepted);
    expect(connection.async_request_with_context({
                                                     .id = id,
                                                     .data = data,
                                                     .completion = [&](auto result, auto context) {
                                                       expect(result && **result == *data);
                                                       expect(!context.ended_session);
                                                       ++completions;
                                                     },
                                                 },
                                                 new_session) == submission_result::accepted);
    expect(wait_for("deliveries for the current session", [&] {
      return messages >= 1 && completions >= 2;
    }));
    expect(messages.load() == 1);
    expect(requests.load() == 2);
    expect(stale_completions.load() == 0);
    expect(cancelled_session.load() == 0);

    connection.async_cancel_peer(id, new_session);
    expect(wait_for("the matching session to be cancelled", [&] {
      return cancelled_session == new_session;
    }));
    expect(!impl::transport_test_access::has_peer(connection, id));
  };

  "a stale session does not schedule invalidation for a full send queue"_test = [] {
    impl::send_submission_queue submissions(1, 1);
    const auto current = std::make_shared<peer::session_identity>();
    const auto old = std::make_shared<peer::session_identity>();
    expect(submissions.reserve(1, 1, current->id, nullptr).result == submission_result::retryable);
    submissions.mark_ready(1, current);

    auto active = submissions.reserve(1, 1, current->id, nullptr);
    expect(active.result == submission_result::accepted);
    const auto stale = submissions.reserve(1, 1, old->id, nullptr);
    expect(stale.result == submission_result::session_mismatch);
    expect(!stale.session);
    expect(!stale.reserved);

    active.reserved.reset();
    expect(submissions.reserve(1, 1, current->id, nullptr).result == submission_result::accepted);
  };

  "accepted request retains the ended session when cancelled before sending"_test = [&] {
    auto service = make_transport<pqrs::osx::xpc::listener>(dispatcher);
    auto client = impl::transport_test_access::make<client_options>(
        dispatcher, client_options({
                        .common_parameters = {},
                        .client_parameters = {.endpoint = start_listener(service)},
                    }));
    std::atomic<peer_id> peer{0};
    std::atomic<session_id> ready_session{0}, closed_session{0}, failed_session{0};
    std::atomic_bool request_failed{false};
    auto connection = client.connect({
        .session_started = [&](const auto& context) {
          ready_session = context.session;
          peer = context.id;
        },
        .session_ended = [&](const auto& context, const auto&) {
          closed_session = context.session;
        },
    });
    client.async_start();
    expect(wait_for("a ready peer", [&] {
      return peer != 0;
    })) << fatal;
    const auto original_peer = peer.load();
    const auto original_session = ready_session.load();

    auto blocked = std::make_shared<std::promise<void>>();
    std::promise<void> release;
    auto released = std::make_shared<std::future<void>>(release.get_future());
    impl::transport_test_access::enqueue(client, ^{
      blocked->set_value();
      released->wait();
    });
    blocked->get_future().wait();
    // The cancel is ahead of the request on the native queue, but the
    // submission still sees the session as ready while the queue is blocked.
    client.async_cancel_peer(original_peer, original_session);
    auto submission = client.async_request_with_context({
        .id = original_peer,
        .data = std::make_shared<const std::vector<uint8_t>>(),
        .completion = [&](auto result, auto context) {
          failed_session = context.ended_session.value_or(0);
          request_failed = !result && result.error() == make_error_code(errc::not_ready);
        },
    });
    release.set_value();
    expect(submission == submission_result::accepted);
    expect(wait_for("the queued failure and its peer invalidation", [&] {
      return request_failed && closed_session != 0;
    }));
    expect(failed_session.load() == original_session);
    expect(closed_session.load() == original_session);
  };

  "an invalidation reply carries the ended session before the connection event"_test = [&] {
    auto service = make_transport<pqrs::osx::xpc::listener>(dispatcher);
    std::promise<reply_token> request_received;
    auto listener_subscription = service->connect({
        .request_received = [&](const auto& context, const auto&) {
          request_received.set_value(context.reply);
        },
    });
    auto connection = impl::transport_test_access::make<client_options>(
        dispatcher, client_options({
                        .common_parameters = {},
                        .client_parameters = {.endpoint = start_listener(service)},
                    }));
    std::atomic<peer_id> peer{0};
    std::atomic<session_id> ready_session{0}, closed_session{0};
    auto subscription = connection.connect({
        .session_started = [&](const auto& context) {
          ready_session = context.session;
          peer = context.id;
        },
        .session_ended = [&](const auto& context, const auto& error) {
          if (error == make_error_code(errc::connection_invalid)) {
            closed_session = context.session;
          }
        },
    });
    connection.async_start();
    expect(wait_for("a ready peer", [&] {
      return peer != 0;
    })) << fatal;
    const auto original_peer = peer.load();
    const auto original_session = ready_session.load();

    std::promise<request_completion_context> completed;
    expect(connection.async_request_with_context({
               .id = original_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(),
               .completion = [&](auto result, auto context) {
                 expect(!result && result.error() == make_error_code(errc::connection_invalid));
                 completed.set_value(context);
               },
           }) == submission_result::accepted);
    auto request = request_received.get_future();
    expect(request.wait_for(5s) == std::future_status::ready) << fatal;
    auto reply = request.get();

    impl::transport_test_access::deliver_invalid_reply(connection, original_peer);
    auto result = completed.get_future();
    expect(result.wait_for(5s) == std::future_status::ready) << fatal;
    expect(result.get().ended_session.value_or(0) == original_session);
    expect(wait_for("the peer invalidation", [&] {
      return closed_session == original_session;
    }));
  };

  "send submission congestion invalidates only the affected XPC peer"_test = [&] {
    for (bool listener_congested : {false, true}) {
      const common_options::parameters limits{
          .tick_interval = 20ms,
          .max_pending_send_count = 1,
          .max_pending_send_bytes = 2,
      };
      const common_options::parameters normal{.tick_interval = 20ms};
      std::atomic<peer_id> client_peer = 0;
      std::atomic<peer_id> server_target = 0;
      std::atomic<peer_id> server_other = 0;
      std::atomic<peer_id> other_peer = 0;
      std::atomic_size_t ready_count = 0;
      std::atomic_size_t other_ready_count = 0;
      std::atomic_size_t overflow_errors = 0;
      std::atomic_size_t recovered_messages = 0;
      std::atomic_size_t unrelated_messages = 0;

      auto listener = impl::transport_test_access::make<listener_options>(
          dispatcher,
          listener_options(listener_congested ? limits : normal));
      auto listener_subscription = listener.connect({
          .session_started = [&](const auto& context) {
            if (server_target == 0) {
              server_target = context.id;
            } else if (server_other == 0) {
              server_other = context.id;
            }
          },
          .session_ended = [&](const auto& context, const auto& error) {
            if (listener_congested && context.id == server_target && error == make_error_code(errc::send_queue_full)) {
              ++overflow_errors;
            }
          },
          .message_received = [&](const auto& context, const auto& data) {
            if (*data == std::vector<uint8_t>{42}) {
              ++recovered_messages;
            }
            if (context.id == server_other && *data == std::vector<uint8_t>{43}) {
              ++unrelated_messages;
            }
          },
      });

      const auto endpoint = start_listener(listener);
      auto target = impl::transport_test_access::make<client_options>(
          dispatcher, client_options({
                          .common_parameters = listener_congested ? normal : limits,
                          .client_parameters = {.reconnect_interval = 20ms, .endpoint = endpoint},
                      }));
      auto other = make_transport<pqrs::osx::xpc::client>(dispatcher, client_options({.common_parameters = normal,
                                                                                      .client_parameters = {.reconnect_interval = 20ms, .endpoint = endpoint}}));
      auto target_subscription = target.connect({
          .session_started = [&](const auto& context) {
            client_peer = context.id;
            ++ready_count;
          },
          .session_ended = [&](const auto&, const auto& error) {
            if (!listener_congested && error == make_error_code(errc::send_queue_full)) {
              ++overflow_errors;
            }
          },
      });
      auto other_subscription = other->connect({
          .session_started = [&](const auto& context) {
            other_peer = context.id;
            ++other_ready_count;
          },
      });
      target.async_start();
      expect(wait_for("the target XPC peer", [&] {
        return ready_count == 1 && server_target != 0;
      })) << fatal;
      other->async_start();
      expect(wait_for("the other XPC peer", [&] {
        return other_ready_count == 1 && server_other != 0;
      })) << fatal;
      const auto server_id = server_target.load();
      const auto client_id = client_peer.load();

      auto request = [&](std::vector<uint8_t> payload, completion callback) {
        auto data = std::make_shared<const std::vector<uint8_t>>(std::move(payload));
        return listener_congested ? listener.async_request({server_id, data, std::move(callback)})
                                  : target.async_request({client_id, data, std::move(callback)});
      };
      std::atomic_size_t rejected_completions = 0;
      auto rejected = [&](auto) {
        ++rejected_completions;
      };

      auto send = [&](std::vector<uint8_t> payload) {
        auto data = std::make_shared<const std::vector<uint8_t>>(std::move(payload));
        return listener_congested ? listener.async_send(server_id, data) : target.async_send(client_id, data);
      };
      expect(send({1, 2, 3}) == submission_result::permanent_failure);
      expect(request({1, 2, 3}, rejected) == submission_result::permanent_failure);
      expect(overflow_errors == 0);

      auto queue_blocked = std::make_shared<std::promise<void>>();
      std::promise<void> release_queue;
      auto released = std::make_shared<std::future<void>>(release_queue.get_future());
      dispatch_block_t block = ^{
        queue_blocked->set_value();
        released->wait();
      };
      if (listener_congested) {
        impl::transport_test_access::enqueue(listener, block);
      } else {
        impl::transport_test_access::enqueue(target, block);
      }
      queue_blocked->get_future().wait();

      auto promise = std::make_shared<std::promise<std::error_code>>();
      auto admitted = promise->get_future();
      expect(request({1, 2}, [promise](auto response) {
               promise->set_value(response ? std::error_code{} : response.error());
             }) == submission_result::accepted);
      expect(send({3}) == submission_result::retryable);
      expect(request({3}, rejected) == submission_result::retryable);
      release_queue.set_value();

      expect(admitted.wait_for(3s) == std::future_status::ready) << fatal;
      expect(admitted.get() == make_error_code(errc::send_queue_full));
      expect(wait_for("the reconnected XPC peer", [&] {
        return ready_count == 2 && overflow_errors == 1;
      })) << fatal;

      expect(target.async_send(client_peer, std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{42})) == submission_result::accepted);
      expect(other->async_send(other_peer, std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{43})) == submission_result::accepted);
      expect(wait_for("messages on both XPC connections", [&] {
        return recovered_messages == 1 && unrelated_messages == 1;
      }));
      expect(other_ready_count == 1);
      expect(rejected_completions == 0);
    }
  };

  "XPC receive reservations span peers and disconnects"_test = [] {
    pqrs::not_null_shared_ptr_t<std::atomic_size_t> total = std::make_shared<std::atomic_size_t>(0);
    std::shared_ptr<const void> held;
    {
      peer first(connection{});
      held = first.reserve_receive_slot(2, total, 2);
      expect(static_cast<bool>(held));
    }

    peer second(connection{});
    peer third(connection{});
    auto second_delivery = second.reserve_receive_slot(2, total, 2);
    expect(static_cast<bool>(second_delivery));
    expect(!third.reserve_receive_slot(2, total, 2));

    held.reset();
    expect(static_cast<bool>(third.reserve_receive_slot(2, total, 2)));
    second_delivery.reset();
    expect(total->load() == 0_u);
  };

  "receive delivery overflow closes and reconnects the XPC connection"_test = [&] {
    enum class delivery { message,
                          request,
                          reply };
    for (auto mode : {delivery::message, delivery::request, delivery::reply}) {
      const bool receiving_replies = mode == delivery::reply;
      auto receiver_time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto receiver_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(receiver_time_source);
      // Exercise the total limit for messages and replies, and the peer limit for requests.
      const common_options::parameters limited = mode == delivery::request
                                                     ? common_options::parameters{.tick_interval = 20ms, .max_pending_receive_count = 1}
                                                     : common_options::parameters{.tick_interval = 20ms, .max_total_pending_receive_count = 1};
      const common_options::parameters normal{.tick_interval = 20ms};
      std::atomic<peer_id> listener_peer = 0, client_peer = 0;
      std::atomic_size_t listener_ready = 0, client_ready = 0;
      std::atomic_size_t received = 0, invalidated = 0, overflow_completions = 0;
      std::vector<reply_token> held_replies;
      const auto data = std::make_shared<const std::vector<uint8_t>>(1, 42);
      auto overflow = [&](const auto&, const auto& error) {
        if (error == make_error_code(errc::receive_queue_full)) {
          ++invalidated;
        }
      };

      auto listener = impl::transport_test_access::make<listener_options>(
          receiving_replies ? dispatcher : receiver_dispatcher,
          listener_options(receiving_replies ? normal : limited));
      auto listener_subscription = listener.connect({
          .session_started = [&](const auto& context) {
            listener_peer = context.id;
            ++listener_ready;
          },
          .session_ended = overflow,
          .message_received = [&](const auto&, const auto&) {
            ++received;
          },
          .request_received = [&](const auto& context, auto data) {
            if (receiving_replies) {
              expect(listener.async_reply(context.reply, data) == submission_result::accepted);
            } else {
              held_replies.push_back(context.reply);
              ++received;
            }
          },
      });
      auto client = impl::transport_test_access::make<client_options>(
          receiving_replies ? receiver_dispatcher : dispatcher,
          client_options({
              .common_parameters = receiving_replies ? limited : normal,
              .client_parameters = {.reconnect_interval = 20ms, .endpoint = start_listener(listener)},
          }));
      auto client_subscription = client.connect({
          .session_started = [&](const auto& context) {
            client_peer = context.id;
            ++client_ready;
          },
          .session_ended = overflow,
      });
      client.async_start();
      expect(wait_for("both XPC peers before testing receive overflow", [&] {
        return listener_ready == 1 && client_ready == 1;
      })) << fatal;

      auto submit = [&] {
        if (mode == delivery::message) {
          return client.async_send(client_peer, data);
        }
        pqrs::osx::xpc::completion callback;
        if (receiving_replies) {
          callback = [&](auto result) {
            if (result) {
              expect(**result == *data);
              ++received;
            } else if (result.error() == make_error_code(errc::receive_queue_full)) {
              ++overflow_completions;
            } else {
              expect(false) << "unexpected reply failure";
            }
          };
        }
        return client.async_request({client_peer, data, std::move(callback)});
      };

      expect(submit() == submission_result::accepted);
      expect(wait_for("one delivery before blocking the receiver dispatcher", [&] {
        return received == 1;
      })) << fatal;

      const auto previous_client = client_peer.load();
      const auto previous_listener = listener_peer.load();
      test_dispatcher_client blocker(receiver_dispatcher);
      auto blocked = std::make_shared<std::promise<void>>();
      std::promise<void> release;
      auto released = std::make_shared<std::future<void>>(release.get_future());
      blocker.enqueue_to_dispatcher([blocked, released] {
        blocked->set_value();
        released->wait();
      });
      blocked->get_future().wait();

      expect(submit() == submission_result::accepted);
      expect(submit() == submission_result::accepted);
      const auto closed = wait_for("the transport to close while dispatcher delivery is stalled", [&] {
        return receiving_replies
                   ? !impl::transport_test_access::has_peer(client, previous_client)
                   : !impl::transport_test_access::has_peer(listener, previous_listener);
      });
      expect(received == 1);
      release.set_value();
      blocker.detach_from_dispatcher();
      expect(closed) << fatal;

      // Native XPC can reuse the non-overflowing side's peer ID after interruption.
      expect(wait_for("both peers to become ready after receive overflow", [&] {
        return client_ready == 2 && listener_ready == 2;
      })) << fatal;
      expect(invalidated.load() == 1_u);
      expect(received.load() == 2_u);
      expect(overflow_completions.load() == (receiving_replies ? 1u : 0u));

      expect(submit() == submission_result::accepted);
      expect(wait_for("a delivery on the replacement XPC connection", [&] {
        return received == 3;
      }));
    }
  };

  "request capacity and submission deadlines invalidate the XPC peer"_test = [&] {
    for (bool expires_in_queue : {false, true}) {
      const auto expected_error = make_error_code(expires_in_queue ? errc::request_timeout
                                                                   : errc::too_many_requests);
      const auto timeout = expires_in_queue ? 250ms : 15s;
      constexpr size_t request_limit = 2;
      const size_t request_count = expires_in_queue ? 1 : request_limit + 1;
      const auto held_payload = std::make_shared<const std::vector<uint8_t>>(1, 1);
      const auto echo_payload = std::make_shared<const std::vector<uint8_t>>(1, 42);
      std::vector<reply_token> held_replies;
      std::atomic<peer_id> id = 0, listener_peer_id = 0;
      std::atomic_size_t connections = 0, invalidations = 0, failed = 0, unexpected = 0;
      std::atomic_size_t expired_deliveries = 0;
      std::atomic_bool echo_received = false;

      auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher);
      auto listener_subscription = listener->connect({
          .session_started = [&](const auto& context) {
            listener_peer_id = context.id;
          },
          .request_received = [&](const auto& context, auto data) {
            if (*data == *held_payload) {
              if (expires_in_queue) {
                ++expired_deliveries;
              }
              held_replies.push_back(context.reply);
            } else {
              expect(listener->async_reply(context.reply, data) == submission_result::accepted);
            }
          },
      });
      auto client = impl::transport_test_access::make<client_options>(
          dispatcher, client_options({
                          .common_parameters = {
                              .request_timeout = timeout,
                              .tick_interval = 20ms,
                              .max_pending_request_count = request_limit,
                          },
                          .client_parameters = {.reconnect_interval = 20ms, .endpoint = start_listener(listener)},
                      }));
      auto client_subscription = client.connect({
          .session_started = [&](const auto& context) {
            id = context.id;
            ++connections;
          },
          .session_ended = [&](const auto&, const auto& error) {
            expect(error == expected_error);
            ++invalidations;
          },
      });
      client.async_start();
      expect(wait_for("a ready XPC peer before testing request failures", [&] {
        return connections == 1 && listener_peer_id != 0;
      })) << fatal;

      const auto original_id = id.load();
      if (expires_in_queue) {
        auto blocked = std::make_shared<std::promise<void>>();
        std::promise<void> release;
        auto released = std::make_shared<std::future<void>>(release.get_future());
        impl::transport_test_access::enqueue(client, ^{
          blocked->set_value();
          released->wait();
        });
        blocked->get_future().wait();
        expect(client.async_request({original_id, held_payload, [&](auto result) {
                                       if (!result && result.error() == expected_error) {
                                         ++failed;
                                       }
                                     }}) == submission_result::accepted);
        std::this_thread::sleep_for(timeout + 25ms);
        release.set_value();
      } else {
        for (size_t i = 0; i < request_count; ++i) {
          expect(client.async_request({original_id, held_payload, [&](auto result) {
                                         if (!result && result.error() == expected_error) {
                                           ++failed;
                                         } else {
                                           ++unexpected;
                                         }
                                       }}) == submission_result::accepted);
        }
      }

      expect(wait_for("failed requests and automatic XPC reconnection", [&] {
        return failed == request_count && connections == 2 && invalidations == 1;
      })) << fatal;
      expect(unexpected.load() == 0_u);
      expect(expired_deliveries.load() == 0_u);
      expect(id != original_id);
      expect(client.async_request({id, echo_payload, [&](auto result) {
                                     echo_received = result && **result == *echo_payload;
                                   }}) == submission_result::accepted);
      expect(wait_for("an echo on the replacement XPC connection", [&] {
        return echo_received.load();
      }));
    }
  };

  "rejected replies can be retried and duplicate replies do not invalidate a congested peer"_test = [&] {
    auto payload = [](std::initializer_list<uint8_t> bytes) {
      return std::make_shared<const std::vector<uint8_t>>(bytes);
    };

    std::atomic<peer_id> listener_peer{0};
    std::atomic<peer_id> client_peer{0};
    std::atomic<unsigned int> invalidations{0};
    std::atomic<bool> received_after_congestion{false};
    std::promise<reply_token> saved_token;

    auto listener = impl::transport_test_access::make<listener_options>(
        dispatcher, listener_options(common_options::parameters{
                        .max_pending_send_count = 1,
                        .max_pending_send_bytes = 2,
                    }));
    auto listener_subscription = listener.connect({
        .session_started = [&](const auto& context) {
          listener_peer = context.id;
        },
        .session_ended = [&](const auto&, const auto&) {
          ++invalidations;
        },
        .request_received = [&](const auto& context, const auto&) {
          expect(listener.async_reply(context.reply, payload({1, 2, 3})) == submission_result::permanent_failure);
          expect(listener.async_reply(context.reply, payload({42})) == submission_result::accepted);
          expect(listener.async_reply(context.reply, payload({99})) == submission_result::permanent_failure);
          saved_token.set_value(context.reply);
        },
    });

    auto client = make_transport<pqrs::osx::xpc::client>(dispatcher, client_options({
                                                                         .client_parameters = {.reconnect_interval = 10s, .endpoint = start_listener(listener)},
                                                                     }));
    auto client_subscription = client->connect({
        .session_started = [&](const auto& context) {
          client_peer = context.id;
        },
        .message_received = [&](const auto&, const auto& data) {
          if (*data == std::vector<uint8_t>{44}) {
            received_after_congestion = true;
          }
        },
    });
    client->async_start();
    expect(wait_for("the reply admission peers to become ready", [&] {
      return listener_peer != 0 && client_peer != 0;
    })) << fatal;

    auto completion = std::make_shared<std::promise<bool>>();
    auto completed = completion->get_future();
    expect(client->async_request({
               .id = client_peer,
               .data = payload({1}),
               .completion = [completion](auto result) {
                 completion->set_value(result && **result == std::vector<uint8_t>{42});
               },
           }) == submission_result::accepted);
    expect(completed.wait_for(3s) == std::future_status::ready) << fatal;
    expect(completed.get());
    auto token = saved_token.get_future().get();

    auto blocked = std::make_shared<std::promise<void>>();
    std::promise<void> release_queue;
    auto released = std::make_shared<std::future<void>>(release_queue.get_future());
    impl::transport_test_access::enqueue(listener, ^{
      blocked->set_value();
      released->wait();
    });
    blocked->get_future().wait();
    const auto admitted = listener.async_send(listener_peer, payload({43}));
    const auto duplicate_admitted = listener.async_reply(token, payload({99}));
    release_queue.set_value();

    expect(admitted == submission_result::accepted);
    expect(duplicate_admitted == submission_result::permanent_failure);
    auto drained = std::make_shared<std::promise<void>>();
    auto drained_future = drained->get_future();
    impl::transport_test_access::enqueue(listener, ^{ drained->set_value(); });
    expect(drained_future.wait_for(3s) == std::future_status::ready) << fatal;
    expect(listener.async_send(listener_peer, payload({44})) == submission_result::accepted);
    expect(wait_for("the peer to receive a message after the duplicate reply", [&] {
      return received_after_congestion.load();
    }));
    expect(invalidations == 0);
  };

  "oversized incoming payload is rejected before application dispatch"_test = [&] {
    // Give the client a larger limit so it can send a payload the listener must reject.
    std::atomic<peer_id> client_peer{0};
    std::atomic<int> requests{0}, closed{0};
    std::atomic<bool> aborted{false};

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                             listener_options({
                                                                 .common_parameters = {
                                                                     .max_message_size = 4,
                                                                 },
                                                                 .listener_parameters = {},
                                                             }));
    auto listener_connection = listener->connect({
        .session_ended = [&](auto,
                             const auto&) {
          ++closed;
        },
        .request_received = [&](const auto& context, auto) {
          ++requests;
        },
    });

    auto client = make_transport<pqrs::osx::xpc::client>(dispatcher,
                                                         client_options({
                                                             .common_parameters = {
                                                                 .max_message_size = 8,
                                                             },
                                                             .client_parameters = {
                                                                 .endpoint = start_listener(listener),
                                                             },
                                                         }));
    auto client_connection = client->connect({
        .session_started = [&](const auto& context) {
          auto id = context.id;
          client_peer = id;
        },
    });
    client->async_start();

    expect(wait_for("the size-limit client to become ready", [&] {
      return client_peer != 0;
    })) << fatal;

    // Send five bytes to the four-byte listener and verify rejection before application dispatch.
    expect(client->async_request({
               .id = client_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{1, 2, 3, 4, 5}),
               .completion = [&](auto result) {
                 aborted = !result &&
                           (result.error() == make_error_code(errc::connection_invalid) ||
                            result.error() == make_error_code(errc::connection_interrupted));
               },
           }) == submission_result::accepted);

    expect(wait_for("peer invalidation and the oversized-request failure", [&] {
      return closed != 0 &&
             aborted;
    }));

    expect(requests == 0);
  };

  "native replies correlate out of order and are single use"_test = [&] {
    // Collect two reply tokens, reply in reverse order, and attempt to reuse the first token.
    std::atomic<peer_id> client_peer{0};
    std::atomic<int> completed{0};
    std::atomic<bool> first_matches{false}, second_matches{false};
    std::vector<reply_token> replies;

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                             listener_options({
                                                                 .common_parameters = {},
                                                                 .listener_parameters = {},
                                                             }));
    auto listener_request_connection = listener->connect({
        .request_received = [&](const auto& context,
                                auto) {
          auto reply = context.reply;
          replies.push_back(reply);
          if (replies.size() == 2) {
            expect(listener->async_reply(replies[1],
                                         std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{2})) == submission_result::accepted);
            expect(listener->async_reply(replies[0],
                                         std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{1})) == submission_result::accepted);
            expect(listener->async_reply(replies[0],
                                         std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{99})) == submission_result::permanent_failure);
          }
        },
    });

    auto client = make_transport<pqrs::osx::xpc::client>(dispatcher,
                                                         client_options({
                                                             .common_parameters = {},
                                                             .client_parameters = {
                                                                 .endpoint = start_listener(listener),
                                                             },
                                                         }));
    auto client_connection = client->connect({
        .session_started = [&](const auto& context) {
          auto id = context.id;
          client_peer = id;
        },
    });

    client->async_start();

    expect(wait_for("the reply-order client to become ready", [&] {
      return client_peer != 0;
    })) << fatal;

    // Submit two requests and verify each completion receives its corresponding reply exactly once.
    expect(client->async_request({
               .id = client_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(),
               .completion = [&](auto result) {
                 first_matches = result &&
                                 **result == std::vector<uint8_t>{1};
                 ++completed;
               },
           }) == submission_result::accepted);
    expect(client->async_request({
               .id = client_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(),
               .completion = [&](auto result) {
                 second_matches = result &&
                                  **result == std::vector<uint8_t>{2};
                 ++completed;
               },
           }) == submission_result::accepted);

    expect(wait_for("both out-of-order replies", [&] {
      return completed == 2;
    }));

    expect(first_matches.load());
    expect(second_matches.load());
  };

  "reply tokens cannot be consumed by another transport with the same peer id"_test = [&] {
    // Use two transports with matching numeric peer IDs to test token ownership across transports.
    std::atomic<peer_id> listener_peer{0}, client_peer{0};
    std::atomic<bool> completed{false}, matches{false};

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                             listener_options({
                                                                 .common_parameters = {},
                                                                 .listener_parameters = {},
                                                             }));
    auto listener_connection = listener->connect({
        .session_started = [&](const auto& context) {
          auto id = context.id;
          listener_peer = id;
        },
    });

    auto client = make_transport<pqrs::osx::xpc::client>(dispatcher,
                                                         client_options({
                                                             .common_parameters = {},
                                                             .client_parameters = {
                                                                 .endpoint = start_listener(listener),
                                                             },
                                                         }));
    auto client_connection = client->connect({
        .session_started = [&](const auto& context) {
          auto id = context.id;
          client_peer = id;
        },
    });

    // Try replying from the nonowning transport before the owning listener sends the valid reply.
    auto listener_request_connection = listener->connect({
        .request_received = [&](const auto& context,
                                auto) {
          auto reply = context.reply;
          expect(client->async_reply(reply,
                                     std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{99})) ==
                 submission_result::permanent_failure);
          expect(listener->async_reply(reply,
                                       std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{42})) == submission_result::accepted);
        },
    });

    // Confirm the IDs match, then verify the wrong transport did not consume the reply token.
    client->async_start();

    expect(wait_for("both token-ownership peers to become ready", [&] {
      return listener_peer != 0 &&
             client_peer != 0;
    })) << fatal;

    expect(listener_peer.load() == client_peer.load()) << fatal;

    expect(client->async_request({
               .id = client_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(),
               .completion = [&](auto result) {
                 matches = result &&
                           **result == std::vector<uint8_t>{42};
                 completed = true;
               },
           }) == submission_result::accepted);

    expect(wait_for("the reply from the owning listener", [&] {
      return completed.load();
    }));

    expect(matches.load());
  };

  "discarding a reply does not interrupt the connection"_test = [&] {
    // Discard the first reply token and reply to the next request on the same connection.
    std::atomic<peer_id> client_peer{0};
    std::atomic<int> requests{0}, session_ends{0}, completed{0};
    std::atomic<bool> discarded{false}, replied{false};

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                             listener_options({
                                                                 .common_parameters = {},
                                                                 .listener_parameters = {},
                                                             }));
    auto listener_request_connection = listener->connect({
        .request_received = [&](const auto& context,
                                auto) {
          auto reply = context.reply;
          if (++requests > 1) {
            expect(listener->async_reply(reply,
                                         std::make_shared<const std::vector<uint8_t>>(std::vector<uint8_t>{7})) == submission_result::accepted);
          }
        },
    });

    auto client = make_transport<pqrs::osx::xpc::client>(dispatcher,
                                                         client_options({
                                                             .common_parameters = {},
                                                             .client_parameters = {
                                                                 .endpoint = start_listener(listener),
                                                             },
                                                         }));
    auto client_connection = client->connect({
        .session_started = [&](const auto& context) {
          auto id = context.id;
          client_peer = id;
        },
        .session_ended = [&](const auto&, const auto&) {
          ++session_ends;
        },
    });

    client->async_start();

    expect(wait_for("the discarded-reply client to become ready", [&] {
      return client_peer != 0;
    })) << fatal;

    // The discarded token must fail only its request with connection_interrupted.
    expect(client->async_request({
               .id = client_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(),
               .completion = [&](auto result) {
                 discarded = !result &&
                             result.error() == make_error_code(errc::connection_interrupted);
                 ++completed;
               },
           }) == submission_result::accepted);

    expect(wait_for("the discarded-reply failure", [&] {
      return completed == 1;
    }));

    // After the request failure, verify the same peer remains usable without an interruption signal.
    expect(discarded.load());

    expect(client->async_request({
               .id = client_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(),
               .completion = [&](auto result) {
                 replied = result &&
                           **result == std::vector<uint8_t>{7};
                 ++completed;
               },
           }) == submission_result::accepted);

    expect(wait_for("the next reply on the same connection", [&] {
      return completed == 2;
    }));

    expect(replied.load());
    expect(session_ends == 0);
  };

  "client verifies the signature of native handshake replies"_test = [&] {
    // Require a signature that the listener cannot satisfy when returning the handshake reply.
    std::atomic<int> admitted{0}, terminations{0}, session_ends{0};

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                             listener_options({
                                                                 .common_parameters = {},
                                                                 .listener_parameters = {},
                                                             }));

    auto client = make_transport<pqrs::osx::xpc::client>(
        dispatcher,
        client_options({
            .common_parameters = {
                .signing_requirement = "identifier \"org.pqrs.untrusted-never-match\"",
                .tick_interval = 20ms,
            },
            .client_parameters = {
                .reconnect_interval = 20ms,
                .endpoint = start_listener(listener),
            },
        }));
    auto client_connection = client->connect({
        .client_recovery_required = [&](const auto& request) {
          expect(request.error == make_error_code(errc::signature_rejected));
          expect(request.recommended_action == client_recovery_action::recreate_client_after_peer_update);
          ++terminations;
        },
        .session_started = [&](const auto&) {
          ++admitted;
        },
        .session_ended = [&](const auto&, const auto&) {
          ++session_ends;
        },
    });

    // Verify signature rejection is reported once and the client never admits the peer.
    client->async_start();

    expect(wait_for("handshake signature rejection", [&] {
      return terminations != 0;
    }));

    expect(admitted == 0);

    // The short retry interval above would produce more rejections unless signature rejection stops the client.
    std::this_thread::sleep_for(100ms);
    expect(terminations == 1);
    expect(session_ends == 0);
  };

  "async_stop completes after client and listener session cleanup"_test = [&] {
    std::atomic_size_t listener_starts{0}, client_starts{0}, received{0};
    std::atomic<peer_id> first_peer{0};
    std::atomic<session_id> first_session{0};
    std::unordered_set<session_id> listener_sessions;
    std::size_t client_ends = 0;
    std::optional<reply_token> pending_reply;
    std::promise<void> request_cancelled;
    std::promise<std::size_t> client_stopped, listener_stopped, listener_stopped_again;
    auto service = make_transport<pqrs::osx::xpc::listener>(dispatcher);
    auto listener_subscription = service->connect({
        .session_started = [&](const auto& context) {
          listener_sessions.insert(context.session);
          ++listener_starts;
        },
        .session_ended = [&](const auto& context, const auto&) {
          expect(listener_sessions.erase(context.session) == 1_u);
        },
        .request_received = [&](const auto& context, const auto&) {
          // Keep the request pending until the client cancels it.
          pending_reply = context.reply;
          ++received;
        },
    });
    auto throwing_subscription = service->connect({
        .session_ended = [](const auto&, const auto& error) {
          if (error == make_error_code(errc::cancelled)) {
            throw std::runtime_error("session cleanup failed");
          }
        },
    });

    const client_options options({
        .common_parameters = {.request_timeout = 30s},
        .client_parameters = {.endpoint = start_listener(service)},
    });
    constexpr auto client_count = 3uz;
    std::array<std::unique_ptr<client>, client_count> clients;
    std::array<pqrs::signal_slot::scoped_connection, client_count> subscriptions;
    for (std::size_t i = 0; i < client_count; ++i) {
      clients[i] = make_transport<pqrs::osx::xpc::client>(dispatcher, options);
      subscriptions[i] = clients[i]->connect({
          .session_started = [&, i](const auto& context) {
            if (i == 0) {
              first_peer = context.id;
              first_session = context.session;
            }
            ++client_starts;
          },
          .session_ended = [&, i](const auto& context, const auto& error) {
            if (i == 0) {
              expect(context.session == first_session.load());
              expect(error == make_error_code(errc::cancelled));
              ++client_ends;
            }
          },
      });
      clients[i]->async_start();
    }

    expect(wait_for("all XPC sessions to start", [&] {
      return client_starts == client_count && listener_starts == client_count;
    })) << fatal;

    auto pending_request = request_cancelled.get_future();
    auto payload = pqrs::not_null_shared_ptr_t<const std::vector<uint8_t>>(std::make_shared<const std::vector<uint8_t>>());
    expect(clients.front()->async_request_with_context({
               .id = first_peer.load(),
               .data = payload,
               .completion = [&](auto result, auto context) {
                 expect(!result && result.error() == make_error_code(errc::cancelled));
                 expect(context.ended_session == first_session.load());
                 request_cancelled.set_value();
               },
           }) == submission_result::accepted);
    expect(wait_for("a pending XPC request", [&] {
      return received.load() == 1;
    })) << fatal;

    auto client_stop = client_stopped.get_future();
    clients.front()->async_stop([&] {
      expect(clients.front()->dispatcher_thread());
      client_stopped.set_value(client_ends);
    });
    expect(client_stop.wait_for(5s) == std::future_status::ready) << fatal;
    expect(client_stop.get() == 1_u);
    expect(pending_request.wait_for(0s) == std::future_status::ready);
    expect(clients.front()->async_send(first_peer.load(), payload) == submission_result::permanent_failure);
    clients.front().reset();

    auto listener_stop = listener_stopped.get_future();
    service->async_stop([&] {
      expect(service->dispatcher_thread());
      listener_stopped.set_value(listener_sessions.size());
    });
    auto repeated_listener_stop = listener_stopped_again.get_future();
    service->async_stop([&] {
      listener_stopped_again.set_value(listener_sessions.size());
    });
    expect(listener_stop.wait_for(5s) == std::future_status::ready) << fatal;
    expect(repeated_listener_stop.wait_for(5s) == std::future_status::ready) << fatal;
    expect(listener_stop.get() == 0_u);
    expect(repeated_listener_stop.get() == 0_u);
    expect(!service->copy_endpoint());
  };

  "async_stop rejects submissions before queued shutdown begins"_test = [&] {
    using access = impl::transport_test_access;

    std::promise<peer_id> ready;
    std::promise<bool> stopped;
    std::atomic_bool request_completed{false};
    auto service = make_transport<pqrs::osx::xpc::listener>(dispatcher);
    auto connection = impl::transport_test_access::make<client_options>(
        dispatcher, client_options({
                        .client_parameters = {.endpoint = start_listener(service)},
                    }));
    auto subscription = connection.connect({
        .session_started = [&](const auto& context) {
          ready.set_value(context.id);
        },
    });
    auto ready_result = ready.get_future();
    connection.async_start();
    expect(ready_result.wait_for(5s) == std::future_status::ready) << fatal;
    const auto id = ready_result.get();

    std::promise<void> release;
    auto released = release.get_future().share();
    access::enqueue(connection, ^{
      released.wait();
    });

    auto payload = std::make_shared<const std::vector<uint8_t>>();
    expect(connection.async_request({
               .id = id,
               .data = payload,
               .completion = [&](auto) {
                 request_completed = true;
               },
           }) == submission_result::accepted);
    auto stopped_result = stopped.get_future();
    connection.async_stop([&] {
      stopped.set_value(request_completed.load());
    });
    expect(connection.async_request({
               .id = id,
               .data = payload,
               .completion = [](auto) {
                 expect(false);
               },
           }) == submission_result::permanent_failure);
    expect(connection.async_send(id, payload) == submission_result::permanent_failure);
    release.set_value();

    if (expect(stopped_result.wait_for(5s) == std::future_status::ready)) {
      expect(stopped_result.get());
    }
  };

  "async_stop completes queued failure cleanup before notification"_test = [&] {
    using access = impl::transport_test_access;

    std::promise<bool> stopped, stopped_again;
    std::size_t recoveries = 0;
    auto service = impl::transport_test_access::make<listener_options>(dispatcher, listener_options{});
    auto subscription = service.connect({
        .listener_recovery_required = [&](const auto& request) {
          expect(request.error == make_error_code(errc::unexpected_exception));
          ++recoveries;
        },
    });
    expect(static_cast<bool>(start_listener(service)));

    std::promise<void> release_stop, release_recovery;
    auto stop_released = release_stop.get_future().share();
    auto recovery_released = release_recovery.get_future().share();
    access::enqueue(service, ^{
      stop_released.wait();
    });

    // Leave the normal recovery block behind the stop and the second barrier.
    auto stopped_result = stopped.get_future();
    service.async_stop([&] {
      stopped.set_value(recoveries == 1);
    });
    auto repeated_stop = stopped_again.get_future();
    service.async_stop([&] {
      stopped_again.set_value(recoveries == 1);
    });
    access::enqueue(service, ^{
      recovery_released.wait();
    });
    access::enqueue_throwing_notification(service);
    expect(wait_for("the dispatcher to record the XPC failure", [&] {
      return access::has_failed(service);
    }));
    release_stop.set_value();

    const auto status = stopped_result.wait_for(5s);
    const auto repeated_status = repeated_stop.wait_for(5s);
    release_recovery.set_value();
    if (expect(repeated_status == std::future_status::ready)) {
      expect(repeated_stop.get());
    }
    if (expect(status == std::future_status::ready)) {
      expect(stopped_result.get());
    }
    expect(!service.copy_endpoint());
  };

  "async_stop before start is permanent and repeatable"_test = [&] {
    std::promise<void> first_stop, second_stop;
    auto first = first_stop.get_future();
    auto second = second_stop.get_future();
    std::atomic_size_t starts{0};
    auto service = make_transport<pqrs::osx::xpc::listener>(dispatcher);
    auto subscription = service->connect({
        .listener_started = [&] {
          ++starts;
        },
    });

    service->async_stop([&] {
      first_stop.set_value();
    });
    service->async_start();
    service->async_stop([&] {
      second_stop.set_value();
    });
    expect(first.wait_for(5s) == std::future_status::ready);
    expect(second.wait_for(5s) == std::future_status::ready);
    expect(starts.load() == 0_u);
    expect(!service->copy_endpoint());
  };

  "listener reports setup failure before a session starts"_test = [&] {
    std::atomic<int> starts{0}, ends{0}, failures{0};
    auto service = make_transport<pqrs::osx::xpc::listener>(dispatcher);
    auto subscription = service->connect({
        .session_started = [&](const auto&) {
          ++starts;
        },
        .session_ended = [&](const auto&, const auto&) {
          ++ends;
        },
        .peer_setup_failed = [&](const auto& context, const auto& error) {
          expect(error == make_error_code(errc::invalid_message));
          expect(!context.identity);
          ++failures;
        },
    });

    auto native_client = connection::create_client(
        client_options({.client_parameters = {.endpoint = start_listener(service)}}),
        dispatch_get_global_queue(QOS_CLASS_DEFAULT, 0));
    expect(native_client.get() != nullptr) << fatal;
    native_client.set_event_handler(^(xpc_object_t){});
    native_client.resume();
    expect(native_client.send_message(dictionary{}));

    expect(wait_for("the pre-handshake peer failure", [&] {
      return failures != 0;
    }));
    expect(failures == 1);
    expect(starts == 0);
    expect(ends == 0);
  };

  "signature requirement rejects a peer before application messages"_test = [&] {
    // Configure the listener to reject the connecting executable before accepting application traffic.
    std::atomic<int> admitted{0}, requests{0}, connection_failures{0};

    auto listener = make_transport<pqrs::osx::xpc::listener>(
        dispatcher,
        listener_options({
            .common_parameters = {
                .signing_requirement = "identifier \"org.pqrs.untrusted-never-match\"",
            },
            .listener_parameters = {},
        }));
    auto listener_connection = listener->connect({
        .session_started = [&](const auto&) {
          ++admitted;
        },
        .request_received = [&](const auto& context, auto) {
          ++requests;
        },
    });

    auto client = make_transport<pqrs::osx::xpc::client>(dispatcher,
                                                         client_options({
                                                             .common_parameters = {
                                                                 .request_timeout = 100ms,
                                                                 .tick_interval = 20ms,
                                                             },
                                                             .client_parameters = {
                                                                 .endpoint = start_listener(listener),
                                                             },
                                                         }));
    auto client_connection = client->connect({
        .connection_retry_scheduled = [&](const auto&) {
          ++connection_failures;
        },
    });

    // Verify the client observes failure and the listener admits no peer or request.
    client->async_start();

    expect(wait_for("listener signature rejection", [&] {
      return connection_failures != 0;
    }));

    expect(admitted == 0);
    expect(requests == 0);
    expect(connection_failures == 1);
  };

  "invalid signature requirement fails closed"_test = [&] {
    // Provide a malformed signing requirement and observe listener startup signals.
    std::atomic<int> bound{0}, failed{0};

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                             listener_options({
                                                                 .common_parameters = {
                                                                     .signing_requirement = "not a valid requirement ???",
                                                                 },
                                                                 .listener_parameters = {},
                                                             }));
    auto listener_connection = listener->connect({
        .listener_started = [&] {
          ++bound;
        },
        .listener_recovery_required = [&](const auto& request) {
          expect(request.error == make_error_code(errc::invalid_signing_requirement));
          expect(request.recommended_action == listener_recovery_action::correct_configuration);
          ++failed;
        },
    });

    // Startup must fail rather than silently accepting connections without the requirement.
    listener->async_start();

    expect(wait_for("invalid signing requirement startup failure", [&] {
      return failed != 0;
    }));

    expect(bound == 0);
  };

  "invalid named listener recommends restarting the process"_test = [&] {
    std::atomic<int> terminated{0};

    // This test process is not a launchd job that advertises this Mach service,
    // so activating the named listener must invalidate it.
    auto listener = make_transport<pqrs::osx::xpc::listener>(
        dispatcher,
        listener_options({
            .common_parameters = {},
            .listener_parameters = {
                .service_name = "org.pqrs.cpp-osx-xpc.unregistered-test",
            },
        }));
    auto listener_connection = listener->connect({
        .listener_recovery_required = [&](const auto& request) {
          expect(request.error == make_error_code(errc::connection_invalid));
          expect(request.recommended_action == listener_recovery_action::restart_process);
          ++terminated;
        },
    });

    listener->async_start();

    expect(wait_for("named listener invalidation", [&] {
      return terminated != 0;
    })) << fatal;

    std::this_thread::sleep_for(100ms);
    expect(terminated == 1);
  };

  "invalid client signature requirement fails without retrying"_test = [&] {
    std::atomic<int> failures{0}, completions{0};

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher);
    auto client = make_transport<pqrs::osx::xpc::client>(
        dispatcher,
        client_options({
            .common_parameters = {
                .signing_requirement = "not a valid requirement ???",
                .tick_interval = 20ms,
            },
            .client_parameters = {
                .reconnect_interval = 20ms,
                .endpoint = start_listener(listener),
            },
        }));
    auto client_connection = client->connect({
        .client_recovery_required = [&](const auto& request) {
          expect(request.error == make_error_code(errc::invalid_signing_requirement));
          expect(request.recommended_action == client_recovery_action::correct_configuration);
          ++failures;
        },
    });

    client->async_start();

    expect(wait_for("invalid client signing requirement startup failure", [&] {
      return failures != 0;
    })) << fatal;

    expect(client->async_request({
               .id = 1,
               .data = std::make_shared<const std::vector<uint8_t>>(),
               .completion = [&](auto) {
                 ++completions;
               },
           }) == submission_result::permanent_failure);

    std::this_thread::sleep_for(100ms);
    expect(failures == 1);
    expect(completions == 0);
  };

  "signal exceptions allow remaining subscribers to run before recovery"_test = [&] {
    std::atomic<int> failures{0}, started_observers{0}, failing_recovery_observers{0};
    std::atomic<bool> delivered_before_recovery{false}, correct_error{false}, on_dispatcher{false}, restarted{false};

    auto parent = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                           listener_options({
                                                               .common_parameters = {},
                                                               .listener_parameters = {},
                                                           }));

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                             listener_options({
                                                                 .common_parameters = {},
                                                                 .listener_parameters = {},
                                                             }));
    auto throwing_recovery_connection = listener->connect({
        .listener_recovery_required = [&](const auto&) {
          ++failing_recovery_observers;
          throw std::runtime_error("recovery observer failed");
        },
    });
    pqrs::signal_slot::scoped_connection listener_connection;
    listener_connection = listener->connect({
        .listener_started = [] {
          throw std::runtime_error("listener callback failed");
        },
        .listener_recovery_required = [&](const listener_recovery_request& request) {
          ++failures;
          delivered_before_recovery = started_observers == 1;
          on_dispatcher = listener->dispatcher_thread();
          correct_error = request.error == make_error_code(errc::unexpected_exception) &&
                          request.recommended_action == listener_recovery_action::recreate_listener;
          parent->enqueue_to_dispatcher([&] {
            listener_connection.reset();
            listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                                listener_options({
                                                                    .common_parameters = {},
                                                                    .listener_parameters = {},
                                                                }));
            listener_connection = listener->connect({
                .listener_started = [&] {
                  restarted = true;
                },
            });
            listener->async_start();
          });
        },
    });

    auto started_observer = listener->connect({
        .listener_started = [&] {
          ++started_observers;
        },
    });

    // The recovery handler still runs if an earlier recovery observer throws.
    listener->async_start();

    expect(wait_for("the recreated listener to start", [&] {
      return restarted.load();
    })) << fatal;

    expect(failures == 1);
    expect(started_observers == 1);
    expect(failing_recovery_observers == 1);
    expect(delivered_before_recovery.load());
    expect(correct_error.load());
    expect(on_dispatcher.load());
  };

  "completion exceptions are reported without escaping the dispatcher"_test = [&] {
    // Establish an echo connection and observe terminal errors from the client.
    std::atomic<peer_id> client_peer{0};
    std::atomic<int> failures{0}, completions{0};
    std::atomic<bool> correct_error{false};

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                             listener_options({
                                                                 .common_parameters = {},
                                                                 .listener_parameters = {},
                                                             }));
    auto listener_request_connection = listener->connect({
        .request_received = [&](const auto& context,
                                auto data) {
          auto token = context.reply;
          expect(listener->async_reply(token,
                                       data) == submission_result::accepted);
        },
    });

    auto client = make_transport<pqrs::osx::xpc::client>(dispatcher,
                                                         client_options({
                                                             .common_parameters = {},
                                                             .client_parameters = {
                                                                 .endpoint = start_listener(listener),
                                                             },
                                                         }));
    auto client_connection = client->connect({
        .client_recovery_required = [&](const client_recovery_request& request) {
          correct_error = request.error == make_error_code(errc::unexpected_exception) &&
                          request.recommended_action == client_recovery_action::recreate_client;
          ++failures;
        },
        .session_started = [&](const auto& context) {
          auto id = context.id;
          client_peer = id;
        },
    });

    client->async_start();

    expect(wait_for("the throwing-completion client to become ready", [&] {
      return client_peer != 0;
    })) << fatal;

    // Throw from the reply completion and verify a single error notification without escaping the dispatcher.
    expect(client->async_request({
               .id = client_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(),
               .completion = [&](auto) {
                 ++completions;
                 throw std::runtime_error("completion failed");
               },
           }) == submission_result::accepted);

    expect(wait_for("the reply completion exception report", [&] {
      return failures != 0;
    })) << fatal;

    expect(correct_error.load());
    expect(completions == 1);
    expect(failures == 1);
  };

  "submission before start can be retried without invoking a completion"_test = [&] {
    auto client = make_transport<pqrs::osx::xpc::client>(dispatcher);
    auto payload = std::make_shared<const std::vector<uint8_t>>();
    expect(client->async_send(1, payload) == submission_result::retryable);
    expect(client->async_request({
               .id = 1,
               .data = payload,
               .completion = [](auto) {
                 expect(false);
               },
           }) == submission_result::retryable);

    auto drained = std::make_shared<std::promise<void>>();
    auto future = drained->get_future();
    client->enqueue_to_dispatcher([drained] {
      drained->set_value();
    });
    expect(future.wait_for(3s) == std::future_status::ready);
  };

  "exceptions on the XPC queue stop work without replaying application requests"_test = [&] {
    // Allow submission on this thread but throw when the completion is copied on another thread.
    struct throwing_copy {
      std::thread::id submitting_thread{std::this_thread::get_id()};

      throwing_copy() = default;

      throwing_copy(const throwing_copy& other)
          : submitting_thread(other.submitting_thread) {
        if (std::this_thread::get_id() != submitting_thread) {
          throw std::bad_alloc();
        }
      }

      void operator()(std::expected<pqrs::not_null_shared_ptr_t<const std::vector<uint8_t>>,
                                    std::error_code>) const {}
    };

    // Connect peers and record application requests and dispatcher-thread error notifications.
    std::atomic<peer_id> client_peer{0};
    std::atomic<int> failures{0}, requests{0};
    std::atomic<bool> generic_error{false}, on_dispatcher{false};

    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                             listener_options({
                                                                 .common_parameters = {
                                                                     .tick_interval = 20ms,
                                                                 },
                                                                 .listener_parameters = {},
                                                             }));
    auto listener_request_connection = listener->connect({
        .request_received = [&](const auto& context,
                                auto) {
          ++requests;
        },
    });

    auto client = make_transport<pqrs::osx::xpc::client>(dispatcher,
                                                         client_options({
                                                             .common_parameters = {
                                                                 .tick_interval = 20ms,
                                                             },
                                                             .client_parameters = {
                                                                 .endpoint = start_listener(listener),
                                                             },
                                                         }));
    auto client_connection = client->connect({
        .client_recovery_required = [&](const client_recovery_request& request) {
          on_dispatcher = client->dispatcher_thread();
          generic_error = request.error == make_error_code(errc::unexpected_exception) &&
                          request.recommended_action == client_recovery_action::recreate_client;
          ++failures;
        },
        .session_started = [&](const auto& context) {
          auto id = context.id;
          client_peer = id;
        },
    });

    client->async_start();

    expect(wait_for("the throwing-copy client to become ready", [&] {
      return client_peer != 0;
    })) << fatal;

    // Trigger the copy failure on the XPC queue, then attempt further sends and a restart.
    expect(client->async_request({
               .id = client_peer,
               .data = std::make_shared<const std::vector<uint8_t>>(),
               .completion = throwing_copy{},
           }) == submission_result::accepted);

    expect(wait_for("the XPC queue exception report", [&] {
      return failures != 0;
    })) << fatal;

    static_cast<void>(client->async_send(client_peer,
                                         std::make_shared<const std::vector<uint8_t>>()));

    client->async_start();

    std::cerr << "Waiting 200ms to verify work remains stopped across timer ticks...\n";
    std::this_thread::sleep_for(200ms); // observe multiple 20ms ticks while work stays stopped

    // The terminal failure must be reported once and all application work must remain stopped.
    expect(failures == 1);
    expect(requests == 0);
    expect(generic_error.load());
    expect(on_dispatcher.load());
  };

  // Exercise queued events/timers during destruction under AddressSanitizer.
  "shutdown while connection is starting"_test = [&] {
    // Keep a listener alive while repeatedly destroying clients immediately after starting them.
    auto listener = make_transport<pqrs::osx::xpc::listener>(dispatcher,
                                                             listener_options({
                                                                 .common_parameters = {
                                                                     .tick_interval = 20ms,
                                                                 },
                                                                 .listener_parameters = {},
                                                             }));
    auto endpoint = start_listener(listener);
    for (int i = 0; i < 20; ++i) {
      auto client = make_transport<pqrs::osx::xpc::client>(dispatcher,
                                                           client_options({
                                                               .common_parameters = {
                                                                   .tick_interval = 20ms,
                                                               },
                                                               .client_parameters = {
                                                                   .endpoint = endpoint,
                                                               },
                                                           }));
      client->async_start();
    }

    // Allow several 20ms timer intervals for queued callbacks to expose lifetime errors under AddressSanitizer.
    std::cerr << "Waiting 200ms for callbacks after client destruction...\n";
    std::this_thread::sleep_for(200ms);
  };
}
