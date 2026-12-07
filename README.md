[![Build Status](https://github.com/pqrs-org/cpp-osx-xpc/workflows/CI/badge.svg)](https://github.com/pqrs-org/cpp-osx-xpc/actions)
[![License](https://img.shields.io/badge/license-Boost%20Software%20License-blue.svg)](https://github.com/pqrs-org/cpp-osx-xpc/blob/main/LICENSE.md)

# cpp-osx-xpc

A header-only asynchronous XPC byte transport for macOS.
`pqrs::osx::xpc`.

## Requirements

cpp-osx-xpc depends the following classes.

- [pqrs::dispatcher](https://github.com/pqrs-org/cpp-dispatcher)
- [pqrs::gsl](https://github.com/pqrs-org/cpp-gsl)
- [pqrs::signal_slot](https://github.com/pqrs-org/cpp-signal_slot)

## Install

Copy `include/pqrs` and `vendor/vendor/include` directories into your include directory.

## Refreshing vendored dependencies

Run the following command from the repository root.

```shell
make -C vendor update
```
