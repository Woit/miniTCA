# Store Runtime

This document explains how the Store processes actions, updates state, runs
effects, and exposes state as an `AsyncStream`.

## Core idea

For every action the Store performs:

1. **Reducers (pure):** apply synchronously, left-to-right, producing the next
   `State`.
1. **Middlewares (async):** observe the **updated** snapshot, run effects, and
   return an `AsyncStream<Action>`.
1. **Effects output:** emitted actions are fed back to step 1.

This guarantees that middlewares always see a **post-reducer** snapshot for the
action being processed.

## Function signatures

```swift
public typealias Reducer<State, Action, Environment> =
    (State, Action, Environment) -> State

public typealias Middleware<State, Action, Environment> =
    (State, Action, Environment) async -> AsyncStream<Action>
```

- Reducers are pure and return a new State. They get the same `Environment` the
  Store was created with, so reducers and middlewares never see different ones.
  A reducer may read values from the environment (a constant, a config flag);
  calling its effects (clocks, network, `async` work) belongs in a middleware.
- Middlewares are async and return an `AsyncStream<Action>`. Use `.none` when there
  is nothing to emit.

## Performance notes

- Action cost is *O*(number of reducers + number of middlewares). Keep reducers
  trivial when the action does not belong to them.

- Every action starts one task per middleware, even if it returns `.none`.

- AsyncStream.merge is handy, but if you expect large bursts, batch inside a
  middleware to reduce emission pressure.

## Creating a Store

Define your `State`, `Action`, and `Environment` types, then create a `Store`:

```swift
import Foundation
import miniTCA

public struct AppState: Equatable, Sendable {
    public var counter: Int
}

public enum AppAction: Sendable {
    case increment
    case decrement
}

public struct AppEnvironment: Sendable {
    public var now: @Sendable () -> Date
}

public enum AppLogic {
    public static func reduce(state: AppState, action: AppAction, environment: AppEnvironment) -> AppState {
        var next: AppState = state
        switch action {
        case .increment:
            next.counter += 1

        case .decrement:
            next.counter -= 1
        }
        return next
    }

    public static func middleware(state: AppState, action: AppAction, environment: AppEnvironment) async -> AsyncStream<AppAction> {
        // No side effects for this example
        return .none
    }
}

public let store: Store<AppState, AppAction, AppEnvironment> = Store(
    state: AppState(counter: 0),
    reducers: [AppLogic.reduce],
    middlewares: [AppLogic.middleware],
    env: AppEnvironment(
        now: { Date() }
    ),
    logger: nil
)
```

Note: The Store type is an `actor`, so sending actions and subscribing from
multiple tasks is safe.

## Sending Actions

Send actions to the store to trigger state updates:

```swift
await store.send(.increment)
await store.send(.decrement)
```

## Observing State

`stateStream()` returns an `AsyncStream<State>`. The stream emits the **initial**
snapshot once you subscribe and then emits on **every meaningful change**.

Subscribe to state changes using `stateStream`:

```swift
Task {
    for await state in await store.stateStream() {
        print("Current state: \(state)")
    }
}
```

## Logging

(optional) Enable logging by providing a `StateLogger` and `ActionLogger` during
initialization:

```swift
let store = Store(
    state: AppState(),
    reducers: [...],
    middlewares: [...],
    env: AppEnvironment(),
    logger: (
        { state in print("State: \(state)") },
        { action in print("Action: \(action)") }
    )
)
```

## AsyncStream Utilities

Use the provided `AsyncStream` extensions for convenience:

```swift
// No emissions
let empty: AsyncStream<AppAction> = .none

// Single emission
let one: AsyncStream<AppAction> = .just(.increment)

// Transform a stream
let doubled: AsyncStream<Int> = AsyncStream<Int>.just(21).map { value in
    value * 2
}

// Merge multiple streams into one
let merged: AsyncStream<AppAction> = AsyncStream.merge([
    .just(.increment),
    .just(.decrement)
])
```

## Testing tips

Subscribe **before** sending to avoid missing the first update:

```swift
let states: AsyncStream<AppState> = await store.stateStream()
await store.send(.increment)
```

Prefer waiting for a predicate on the state stream instead of fixed sleeps.

Middlewares are run against the updated state for the current action. Design
your expectations accordingly.
