#pragma once

// (C) Copyright Takayama Fumihiko 2026.
// Distributed under the Boost Software License, Version 1.0.
// (See https://www.boost.org/LICENSE_1_0.txt)

#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <pqrs/gsl.hpp>
#include <utility>

namespace pqrs::osx::xpc::impl {

// Includes connection cancellation, reply handlers, and timer handlers.
// Wait only outside the transport queue, after stopping further work there.
class async_operations final {
  friend class transport_test_access;

  struct state final {
    std::mutex mutex;
    std::condition_variable finished;
    size_t count{0};
  };

public:
  class token final {
  public:
    token(const token& other) : state_(other.state_) {
      if (state_) {
        retain();
      }
    }
    token(token&&) noexcept = default;
    ~token() {
      if (state_) {
        {
          std::lock_guard lock(state_->mutex);
          --state_->count;
        }
        state_->finished.notify_all();
      }
    }

  private:
    friend class async_operations;
    explicit token(const not_null_shared_ptr_t<state>& state) : state_(state.get()) {
      retain();
    }
    void retain() {
      std::lock_guard lock(state_->mutex);
      ++state_->count;
    }
    std::shared_ptr<state> state_;
  };

  [[nodiscard]] token make_token() const {
    return token(state_);
  }

  void wait() const {
    std::unique_lock lock(state_->mutex);
    state_->finished.wait(lock, [&] {
      return state_->count == 0;
    });
  }

private:
  const not_null_shared_ptr_t<state> state_{std::make_shared<state>()};
};

} // namespace pqrs::osx::xpc::impl
