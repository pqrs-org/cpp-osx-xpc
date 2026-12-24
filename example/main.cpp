#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <pqrs/osx/autorelease_pool.hpp>
#include <pqrs/osx/xpc.hpp>
#include <string>

using namespace std::chrono_literals;
using namespace pqrs::osx::xpc;

class application final : public pqrs::dispatcher::dispatcher_client {
  pqrs::dispatcher::dispatcher_client_constructor_exception_guard constructor_guard_{*this};

public:
  explicit application(std::weak_ptr<pqrs::dispatcher::dispatcher> dispatcher)
      : dispatcher_client(dispatcher), dispatcher_(std::move(dispatcher)) {
    constructor_guard_.initialize();
  }

  ~application() override {
    detach_from_dispatcher();
  }

  std::future<int> run() {
    auto future = result_.get_future();
    enqueue_to_dispatcher([this] {
      // Construct and assign on the dispatcher so handlers see initialized owners.
      // nullopt allows unsigned peers for this local demonstration.
      auto result = pqrs::osx::xpc::listener::make({
          .dispatcher = dispatcher_,
          .options = listener_options({
              .common_parameters = {
                  .signing_requirement = std::nullopt,
              },
          }),
          .handlers = {
              .listener_started = [this] {
                create_client();
              },
              .listener_recovery_required = [this](const auto& request) {
                std::cerr << "Listener recovery required: " << request.error.message() << '\n';
                finish(1);
              },
              .peer_setup_failed = [this](const auto&, const auto& error) {
                std::cerr << "Peer setup failed: " << error.message() << '\n';
                finish(1);
              },
              .request_received = [this](const auto& context, auto data) {
                if (listener_->async_reply(context.reply, data) != submission_result::accepted) {
                  std::cerr << "Reply submission rejected\n";
                  finish(1);
                }
              },
          },
      });
      if (!result) {
        std::cerr << "Could not create XPC listener\n";
        finish(1);
        return;
      }
      listener_ = std::move(*result);
    });
    return future;
  }

private:
  void create_client() {
    auto result = pqrs::osx::xpc::client::make({
        .dispatcher = dispatcher_,
        .options = client_options({
            .common_parameters = {.signing_requirement = std::nullopt},
            .client_parameters = {.endpoint = listener_->copy_endpoint()},
        }),
        .handlers = {
            .client_recovery_required = [this](const auto& request) {
              std::cerr << "Client recovery required: " << request.error.message() << '\n';
              finish(1);
            },
            .connection_retry_scheduled = [this](const auto& error) {
              std::cerr << "Connection retry scheduled: " << error.message() << '\n';
              finish(1);
            },
            .session_started = [this](const auto& context) {
              const std::string message = "Hello from cpp-osx-xpc!";
              auto submission = client_->async_request(
                  {
                      .id = context.id,
                      .data = std::make_shared<const std::vector<uint8_t>>(message.begin(), message.end()),
                      .completion = [this, message](auto reply) {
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
                // A replacement session submits a new request when ready.
                std::cerr << "Request can be retried on a ready peer\n";
              } else if (submission == submission_result::permanent_failure) {
                std::cerr << "Request submission permanently rejected\n";
                finish(1);
              }
            },
        },
    });
    if (!result) {
      std::cerr << "Could not create XPC client\n";
      finish(1);
      return;
    }
    client_ = std::move(*result);
  }

  void finish(int status) {
    if (!finished_) {
      finished_ = true;
      result_.set_value(status);
    }
  }

  std::weak_ptr<pqrs::dispatcher::dispatcher> dispatcher_;
  std::promise<int> result_;
  bool finished_{false};
  std::unique_ptr<pqrs::osx::xpc::listener> listener_;
  std::unique_ptr<pqrs::osx::xpc::client> client_;
};

int main() {
  try {
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(
        time_source, pqrs::osx::autorelease_pool::execute_with_autorelease_pool);
    application app(dispatcher);
    auto result = app.run();
    if (result.wait_for(10s) != std::future_status::ready) {
      std::cerr << "Timed out waiting for an echo reply\n";
      return 1;
    }
    return result.get();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
