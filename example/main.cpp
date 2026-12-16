#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <iostream>
#include <memory>
#include <pqrs/osx/autorelease_pool.hpp>
#include <pqrs/osx/xpc.hpp>
#include <string>
#include <vector>

using namespace std::chrono_literals;
using namespace pqrs::osx::xpc;

int main() {
  try {
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(
        time_source,
        pqrs::osx::autorelease_pool::execute_with_autorelease_pool);

    // Keep callback state alive until both transports have been destroyed.
    std::promise<bool> listener_ready;
    auto listener_future = listener_ready.get_future();
    std::atomic<bool> listener_finished{false};
    auto finish_listener = [&](bool ready) {
      if (!listener_finished.exchange(true)) {
        listener_ready.set_value(ready);
      }
    };

    std::promise<int> result;
    auto result_future = result.get_future();
    std::atomic<bool> finished{false};
    auto finish = [&](int status) {
      if (!finished.exchange(true)) {
        result.set_value(status);
      }
    };

    // nullopt allows unsigned peers for this local demonstration.
    // Production applications should supply their own signing requirement.
    auto listener_result = pqrs::osx::xpc::listener::make(dispatcher,
                                                          listener_options({
                                                              .common_parameters = {
                                                                  .signing_requirement = std::nullopt,
                                                              },
                                                              .listener_parameters = {},
                                                          }));
    if (!listener_result) {
      std::cerr << "Invalid listener options\n";
      dispatcher->terminate();
      return 1;
    }
    auto listener = std::move(*listener_result);
    auto listener_connection = listener->connect({
        .listener_started = [&] {
          finish_listener(true);
        },
        .listener_recovery_required = [&](const auto& request) {
          std::cerr << "Listener recovery required: " << request.error.message() << '\n';
          finish_listener(false);
        },
        .peer_setup_failed = [](const auto&, const auto& error) {
          std::cerr << "Peer setup failed: " << error.message() << '\n';
        },
        .request_received = [&](const auto& context, auto data) {
          auto reply = context.reply;
          if (listener->async_reply(reply, data) != submission_result::accepted) {
            std::cerr << "Reply submission rejected\n";
            finish(1);
          }
        },
    });
    listener->async_start();
    if (listener_future.wait_for(5s) != std::future_status::ready ||
        !listener_future.get()) {
      std::cerr << "Listener did not start\n";
      return 1;
    }

    auto client_result = pqrs::osx::xpc::client::make(dispatcher,
                                                      client_options({
                                                          .common_parameters = {
                                                              .signing_requirement = std::nullopt,
                                                          },
                                                          .client_parameters = {
                                                              .endpoint = listener->copy_endpoint(),
                                                          },
                                                      }));
    if (!client_result) {
      std::cerr << "Invalid client options\n";
      listener_connection.reset();
      listener.reset();
      dispatcher->terminate();
      return 1;
    }
    auto client = std::move(*client_result);
    auto client_connection = client->connect({
        .client_recovery_required = [&](const auto& request) {
          std::cerr << "Client recovery required: " << request.error.message() << '\n';
          finish(1);
        },
        .connection_retry_scheduled = [&](const auto& error) {
          std::cerr << "Connection retry scheduled: " << error.message() << '\n';
          finish(1);
        },
        .session_started = [&](const auto& context) {
          auto id = context.id;
          const std::string message = "Hello from cpp-osx-xpc!";
          auto data = std::make_shared<const std::vector<uint8_t>>(message.begin(),
                                                                   message.end());
          auto submission = client->async_request({
                                                      .id = id,
                                                      .data = data,
                                                      .completion = [&, message](auto reply) {
                                                        if (!reply) {
                                                          std::cerr << "Request failed: " << reply.error().message() << '\n';
                                                          finish(1);
                                                        } else if (std::string((*reply)->begin(), (*reply)->end()) != message) {
                                                          std::cerr << "Unexpected echo reply\n";
                                                          finish(1);
                                                        } else {
                                                          std::cout << "Echo reply: " << message << '\n';
                                                          finish(0);
                                                        }
                                                      },
                                                  },
                                                  context.session);
          if (submission == submission_result::retryable ||
              submission == submission_result::session_mismatch) {
            // session_started submits a new request when a replacement session is ready.
            std::cerr << "Request can be retried on a ready peer\n";
          } else if (submission == submission_result::permanent_failure) {
            std::cerr << "Request submission permanently rejected\n";
            finish(1);
          }
        },
    });
    client->async_start();

    if (result_future.wait_for(10s) != std::future_status::ready) {
      std::cerr << "Timed out waiting for an echo reply\n";
      return 1;
    }

    // Destroy transports on the main thread, after their callbacks return.
    return result_future.get();

  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
