#pragma once

// (C) Copyright Takayama Fumihiko 2026.
// Distributed under the Boost Software License, Version 1.0.
// (See https://www.boost.org/LICENSE_1_0.txt)

#include <cstdint>
#include <expected>
#include <functional>
#include <memory>
#include <pqrs/gsl.hpp>
#include <system_error>
#include <vector>

namespace pqrs::osx::xpc {

// Describes local submission. Accepted requests report their eventual result
// through the completion on the dispatcher.
enum class submission_result {
  accepted,
  // A send or request has no ready peer, or pending submissions leave too
  // little room in the queue. Retry with the peer ID from the next peer_ready.
  retryable,

  // Examples include a payload above max_message_size, a payload too large
  // for an empty submission queue, outgoing requests disabled by configuration,
  // or a transport stopped by a terminal error.
  // Replies also fail permanently if the token was already submitted or the
  // original session is unavailable or being closed due to congestion.
  permanent_failure,
};

using peer_id = uint64_t;
using completion = std::function<void(std::expected<pqrs::not_null_shared_ptr_t<const std::vector<uint8_t>>,
                                                    std::error_code>)>;

} // namespace pqrs::osx::xpc
