#pragma once

// (C) Copyright Takayama Fumihiko 2026.
// Distributed under the Boost Software License, Version 1.0.
// (See https://www.boost.org/LICENSE_1_0.txt)

#include <boost/ut.hpp>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

// Declare first in each test so transports and worker threads finish before
// recorded callback results are reported. Only the test thread calls Boost.UT.
class test_expectations final {
  struct recorded_result final {
    bool passed;
    boost::ut::reflection::source_location location;
    std::ostringstream message;
  };

public:
  class result final {
  public:
    explicit result(decltype(boost::ut::expect(true)) immediate)
        : immediate_(std::move(immediate)) {}
    explicit result(std::shared_ptr<recorded_result> recorded)
        : recorded_(std::move(recorded)) {}

    [[nodiscard]] explicit operator bool() const {
      return immediate_ ? static_cast<bool>(*immediate_) : recorded_->passed;
    }

    template <typename Message>
    result& operator<<(const Message& message) {
      if (immediate_) {
        *immediate_ << message;
      } else if (!recorded_->passed) {
        recorded_->message << message;
      }
      return *this;
    }

    result& operator<<(std::remove_cv_t<decltype(boost::ut::fatal)> fatal) {
      if (immediate_) {
        *immediate_ << fatal;
      } else if (!recorded_->passed) {
        // Stop this callback before it can use a value whose check failed.
        // Its recorded failure is reported after the transport has drained.
        throw std::runtime_error("fatal callback expectation failed");
      }
      return *this;
    }

  private:
    std::optional<decltype(boost::ut::expect(true))> immediate_;
    std::shared_ptr<recorded_result> recorded_;
  };

  test_expectations() = default;
  test_expectations(const test_expectations&) = delete;

  ~test_expectations() {
    for (const auto& recorded : recorded_) {
      boost::ut::expect(recorded->passed, recorded->location) << recorded->message.str();
    }
  }

  template <typename Expression>
  result operator()(const Expression& expression,
                    const boost::ut::reflection::source_location& location = boost::ut::reflection::source_location::current()) {
    if (std::this_thread::get_id() == test_thread_) {
      return result(boost::ut::expect(static_cast<bool>(expression), location));
    }

    auto recorded = std::make_shared<recorded_result>(static_cast<bool>(expression), location);
    {
      std::lock_guard lock(mutex_);
      recorded_.push_back(recorded);
    }
    return result(std::move(recorded));
  }

private:
  const std::thread::id test_thread_{std::this_thread::get_id()};
  std::mutex mutex_;
  std::vector<std::shared_ptr<recorded_result>> recorded_;
};
