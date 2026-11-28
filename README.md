# miniTCA

[![CI](https://github.com/Woit/miniTCA/actions/workflows/ci.yml/badge.svg)](https://github.com/Woit/miniTCA/actions/workflows/ci.yml)

An actor-based, TCA-style store for Swift 6, built on the standard library alone.

232 lines of code · 0 dependencies · Swift 6 strict concurrency · iOS 15, macOS 12, tvOS 15, watchOS 8 · reads in 10 minutes

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/images/cycle-dark.svg">
  <img alt="store.send(action) puts the action in a FIFO queue; reducers turn it into new state; subscribers see the state only if it changed; middlewares get the post-reducer state and put the actions they emit at the back of the queue." src=".github/images/cycle-light.svg">
</picture>

One loop, one action at a time: reducers compute the state, middlewares do the work and send actions back into the queue.

## Example

```swift
import miniTCA

enum Action: Sendable { case increment, incrementLater }

let store = Store<Int, Action, Void>(
    state: 0,
    reducers: [{ count, action, _ in
        action == .increment ? count + 1 : count
    }],
    middlewares: [{ _, action, _ in
        guard action == .incrementLater else { return .none }
        try? await Task.sleep(nanoseconds: 1_000_000_000) // a network call, say
        return .just(.increment)
    }],
    env: ()
)

let states = await store.stateStream()
store.send(.increment)
store.send(.incrementLater)

for await count in states {
    print(count) // 0, 1, then 2 a second later
    if count == 2 { break }
}
```

## Six terms

| Term | In miniTCA | ≈ TCA | ≈ Redux |
|------|------------|-------|---------|
| **State** | One `Equatable & Sendable` value for the whole app. | `State` | state |
| **Action** | Something that happened: a tap, a response, a timer. | `Action` | action |
| **Reducer** | `(State, Action, Environment) -> State`: pure and synchronous. Every reducer runs on every action, in order. | the state-mutating part of `Reduce` | reducer |
| **Middleware** | `(State, Action, Environment) async -> AsyncStream<Action>`. Runs **after** the reducers, gets the new state, does the side effects and emits follow-up actions. | `Effect` | an epic in redux-observable, **not** Redux middleware (which runs before reducers) |
| **Environment** | Your dependencies (API client, clock), passed to every reducer and middleware. Swap it in tests. | `@Dependency` | — |
| **Store** | The `actor` that owns the state, queues actions and publishes `stateStream()`. | `Store` | store |

## Design decisions & trade-offs

- **Middleware is `async`.** It can `await` your API before deciding what to emit,
  with no effect DSL. The cost: one `Task` per middleware per action, even when it
  returns `.none`.
- **`send` never waits.** It is `nonisolated`: it enqueues and returns, from any
  thread, without `await`. Follow-ups go to the back of the same queue and never
  jump ahead of actions sent earlier.
- **Left out of TCA on purpose:** macros, the dependency system, `TestStore`,
  navigation and SwiftUI bindings. What is left is the loop, small enough to read
  in one sitting and to own.
- **Limits you should know:**
  - middlewares run concurrently, so the order of their follow-ups is not defined;
  - a running middleware cannot be cancelled: its task runs until its stream finishes;
  - a middleware sees a snapshot of the state; by the time a slow effect finishes,
    the store may have moved on.

CI checks the concurrency claims: TSan, the upcoming Swift features, and a test
that fails if a middleware ever runs on the store's actor.

## Further reading

- [STORE.md](STORE.md): the exact runtime semantics of `Store`: ordering, lifetime, cost, testing.
- [MODULES.md](MODULES.md): splitting a large app into modules with `Module`, `ActionRoute` and `ModuleRegistry`.

## Source stability

miniTCA follows [Semantic Versioning](https://semver.org). The public API is every
declaration marked `public` in the `miniTCA` module, together with the runtime
semantics documented in [STORE.md](STORE.md) and [MODULES.md](MODULES.md): ordering,
lifetime, and what each reducer and middleware sees. Breaking changes to either,
in source or in behavior, come only in a new major version.

Raising the minimum Swift or platform versions is not a breaking change: it comes
in a minor release and is called out in the release notes.

## Installation

```swift
dependencies: [
    .package(url: "https://github.com/Woit/miniTCA.git", from: "1.0.0"),
],
targets: [
    .target(name: "YourTarget", dependencies: ["miniTCA"]),
]
```

## License

MIT, see [LICENSE](LICENSE).
