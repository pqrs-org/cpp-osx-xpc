#pragma once

// (C) Copyright Takayama Fumihiko 2026.
// Distributed under the Boost Software License, Version 1.0.
// (See https://www.boost.org/LICENSE_1_0.txt)

#include "impl/transport.hpp"

namespace pqrs::osx::xpc {

// Handlers and completions run on the supplied dispatcher.
// connection_retry_scheduled reports failures that this client retries
// automatically.
// On client_recovery_required, follow client_recovery_request::recommended_action.
// Destroy the transport to stop it; create a new instance to start again.
// Keep callback state alive until destruction finishes. Defer destruction from
// any handler until signal delivery has returned.
class client final : private impl::transport<client_options> {
public:
  using impl::transport<client_options>::handlers;

  struct make_parameters final {
    // Keep this dispatcher alive until transport destruction finishes.
    std::weak_ptr<pqrs::dispatcher::dispatcher> dispatcher;
    client_options options{};
    client::handlers handlers{};
  };

  // Handlers are installed before automatic startup and retained until destruction.
  // Startup is asynchronous; empty handlers are allowed.
  // session_started reports readiness for application messages.
  // Handlers may run before make() returns. To reference the owning variable safely,
  // create and assign the transport on its dispatcher.
  // Report an unavailable dispatcher or invalid options without throwing.
  // Standard C++ allocation failures may still throw.
  [[nodiscard]] static std::expected<std::unique_ptr<client>, make_error> make(make_parameters parameters) {
    if (!parameters.options.validate()) {
      return std::unexpected(make_error::invalid_options);
    }
    // Hold a strong reference through registration and startup. An expired
    // dispatcher or a rejected registration cannot deliver any notification.
    auto dispatcher = parameters.dispatcher.lock();
    if (!dispatcher) {
      return std::unexpected(make_error::dispatcher_unavailable);
    }
    auto result = std::unique_ptr<client>(new client(dispatcher, parameters.options, std::move(parameters.handlers)));
    if (!result->attached()) {
      return std::unexpected(make_error::dispatcher_unavailable);
    }
    result->start_transport();
    return result;
  }

private:
  client(std::weak_ptr<pqrs::dispatcher::dispatcher> dispatcher,
         const client_options& options,
         handlers callbacks)
      : impl::transport<client_options>(std::move(dispatcher), options, std::move(callbacks)) {}

public:
  // Discards queued dispatcher callbacks and pending work without delivering
  // local session_ended or request-completion notifications. Returns after native
  // connections finish cancelling, reply handlers finish, and the timer is cancelled.
  // Objects retained by the caller, including reply tokens, have their own lifetime.
  // The dispatcher can then be terminated. Destroy outside handlers and the
  // transport's own queue; defer destruction from signal delivery.
  ~client() override = default;

  using impl::transport<client_options>::async_cancel_peer;
  using impl::transport<client_options>::async_reply;
  using impl::transport<client_options>::async_request;
  using impl::transport<client_options>::async_request_parameters;
  using impl::transport<client_options>::async_request_with_context;
  using impl::transport<client_options>::async_request_with_context_parameters;
  using impl::transport<client_options>::async_send;
  using impl::transport<client_options>::connect;
  using impl::transport<client_options>::dispatcher_thread;
  using impl::transport<client_options>::enqueue_to_dispatcher;
};

} // namespace pqrs::osx::xpc
