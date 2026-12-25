#pragma once

#include <boost/ut.hpp>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <pqrs/osx/xpc/error.hpp>
#include <spawn.h>
#include <string>
#include <sys/wait.h>
#include <thread>

extern char** environ;

namespace error_category_lifetime_test {
// Construct before main, so destruction follows any function-local static
// category initialized in main. error_code does not own its category.
inline struct global_error final {
  std::error_code saved;
  bool enabled{false};

  ~global_error() {
    if (enabled) {
      using namespace pqrs::osx::xpc;
      const auto same = make_error_code(errc::cancelled);
      const auto late = make_error_code(errc::request_timeout);
      if (saved != same || &saved.category() != &late.category() ||
          std::string(saved.category().name()) != "xpc" ||
          saved.message() != "XPC connection cancelled" ||
          late.message() != "XPC request timed out") {
        std::abort();
      }
    }
  }
} owner;

inline void prepare() {
  owner.saved = pqrs::osx::xpc::make_error_code(pqrs::osx::xpc::errc::cancelled);
  owner.enabled = true;
}
} // namespace error_category_lifetime_test

inline void run_error_category_test(const char* executable) {
  using namespace boost::ut;

  "error category survives global destruction and late error creation"_test = [&] {
    std::string command = std::filesystem::absolute(executable).string();
    std::string mode = "--error-category-exit";
    char* arguments[]{command.data(), mode.data(), nullptr};
    pid_t child{};
    expect(posix_spawn(&child, command.c_str(), nullptr, nullptr, arguments, environ) == 0) << fatal;
    int status{};
    bool finished = false;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
      const auto result = waitpid(child, &status, WNOHANG);
      if (result == child) {
        finished = true;
        break;
      }
      if (result < 0) { break; }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    if (!finished) {
      kill(child, SIGKILL);
      waitpid(child, &status, 0);
    }
    expect(finished);
    expect(WIFEXITED(status) && WEXITSTATUS(status) == 0);
  };
}
