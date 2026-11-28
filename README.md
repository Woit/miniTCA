# miniTCA

`miniTCA` is a Swift package that provides a tiny, lightweight,
actor-based implementation of a state management system inspired by The
Composable Architecture (TCA). It leverages Swift's concurrency model with
`AsyncStream` to handle state updates, actions, and effects in a structured and
efficient manner.

## Features

- **Actor-based Store**: Ensures thread-safe state management using Swift's
  `actor` model.
- **Reducers and Middlewares**: Compose state transformations synchronously, and
  then handle side effects asynchronously.
- **State and Action Logging**: Optional logging for debugging and monitoring.
- **AsyncStream Utilities**: Includes syntax sugar and extensions for working
  with `AsyncStream` (`.none`, `.just()`, `.seq([])`, or just map another
  stream)

## Installation

To use `miniTCA` in your project, add it as a dependency in your
`Package.swift` file:

```swift
dependencies: [
    .package(url: "https://github.com/Woit/miniTCA.git", branch: "master")
]
```

Then, include it in the target dependencies (optionally):

```swift
.target(
    name: "YourTarget",
    dependencies: [
        .product(name: "miniTCA", package: "miniTCA")
    ]
)
```

## Usage

Main part and heart of this framework is `Store`, you can read more here:

- [STORE.md](STORE.md) — Store runtime, data flow, async streams, logging,
  testing tips

Also, for a projects with a lot of "modules" (incapsulating some business logic)
you may use helpful tooling:

- [MODULES.md](MODULES.md) — Modules tooling: `Module`, `AnyModule`, `CasePath`,
  `ModuleRegistry`

## Contributing

Contributions are welcome! Feel free to open issues or submit pull requests to
improve the package.
