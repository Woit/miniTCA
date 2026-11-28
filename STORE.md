# Store

`Store` is an `actor` that owns the state, processes actions one at a time and
publishes state changes as an `AsyncStream`. This page explains the exact
semantics, shows how to use it, and ends with the API reference.

Contents: [Explanation](#explanation) · [How-to](#how-to) · [Reference](#reference)

## Explanation

### One action, step by step

```mermaid
sequenceDiagram
    accTitle: Processing one action with a follow-up
    accDescr: send enqueues; the store loop dequeues, runs reducers, calls the logger, publishes if changed, then starts one task per middleware; a middleware's follow-up action goes to the back of the same queue.
    autonumber
    participant C as Caller
    participant Q as Action queue (FIFO)
    participant S as Store
    participant Sub as stateStream() subscribers
    participant M as Middleware task

    C->>Q: send(action)
    Note over C: returns at once
    Q->>S: next action
    Note over S: reducers, in order:<br/>newState = r2(r1(state, action, env), action, env)
    Note over S: logger(action, newState), always
    opt newState != state
        S->>Sub: yield newState
    end
    S-)M: Task: middleware(newState, action, env)
    Note over S: done, the next action may start
    M-)Q: follow-up action, to the back of the queue
```

For every action, `Store` does exactly this, in this order
([`process(_:)`](Sources/miniTCA/miniTCA.swift)):

1. **Reducers** run synchronously, in array order. Each one gets the state the
   previous one returned, the action and the environment.
2. **Logger**, if set, is called with the action and the new state, even when
   the state did not change.
3. **Publish.** The new state is stored and yielded to every `stateStream()`
   subscriber, but only if `newState != state`.
4. **Middlewares.** Each middleware is started as its own `Task` with the new
   state, the action and the environment. Every action it emits is appended to
   the action queue.

Steps 1–3 run on the actor without suspending, so no other action can
interleave with them. Step 4 only starts the tasks; the store moves on to the
next action immediately.

### Ordering and concurrency

```mermaid
flowchart TB
    accTitle: Ordering rules
    accDescr: send and middleware output share one FIFO queue; a single loop processes one action at a time; middlewares run concurrently and their outputs interleave.

    A1["send(a)"] --> Q[["one FIFO queue"]]
    A2["send(b)"] --> Q
    Q --> L{{"one loop:<br/>one action at a time"}}
    L -- "Task" --> M1["middleware 1"]
    L -- "Task" --> M2["middleware 2"]
    M1 -- "a′" --> Q
    M2 -. ".none" .-> X(( ))
```

- **One queue for everything.** `send` and middleware output go into the same
  unbounded FIFO queue. If `b` is already queued when `a`'s middleware emits
  `a′`, the store processes `a, b, a′`. A follow-up never jumps the queue.
- **`send` never waits.** It is `nonisolated`: it enqueues and returns, from any
  thread or task, without `await`. Actions sent from one task keep their order.
- **Middlewares are concurrent and unordered.** One `Task` per middleware per
  action, started even if the middleware returns `.none`. Do not rely on one
  middleware's output arriving before another's.
- **Middleware sees a snapshot.** `newState` is a value. By the time a slow
  effect finishes, the store may have moved on; read the current state from a
  later action if it matters.
- **No cancellation.** A running middleware task keeps going until its stream
  finishes. There is no API to cancel it.

### Observing state

`stateStream()` creates an independent subscription that:

- yields the current state immediately;
- then yields every published state, that is every post-reducer state that
  differs from the previous one;
- buffers without limit, so a slow consumer sees every intermediate state;
- finishes when the store is released. To unsubscribe earlier, cancel the task
  that iterates it.

### Lifetime

Nothing inside the store keeps it alive: the processing loop holds it weakly,
and middleware tasks hold only the queue, not the store. When the last
reference to the store goes away:

- queued actions that were not processed yet are dropped;
- every `stateStream()` finishes;
- running middleware tasks continue, but whatever they emit goes nowhere.

### Cost

- Every action calls every reducer. Keep the "not my action" path cheap: return
  the state as is.
- Every action starts one task per middleware, even if it returns `.none`.

## How-to

### Create a store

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

When you pass reducers as closure literals, spell out the generic parameters:
`Store<Int, Int, Void>(state: 0, reducers: [{ state, action, _ in state + action }], …)`.
Without them, Swift 6 infers the closure as non-`Sendable` and rejects it.

### Send actions and observe state

```swift
let states = await store.stateStream()   // subscribe first
store.send(.increment)
store.send(.decrement)

var seen: [Int] = []
for await state in states {
    seen.append(state.counter)
    if seen.count == 3 { break }
}
print(seen)                              // [0, 1, 0]
```

### Log every action

```swift
let store = Store(
    state: AppState(counter: 0),
    reducers: [AppLogic.reduce],
    middlewares: [AppLogic.middleware],
    env: AppEnvironment(now: { Date() }),
    logger: { action, state in print("\(action) -> \(state)") }
)
```

### Test a store

- Subscribe **before** sending, so you see the first change.
- Wait for a predicate on the state stream instead of sleeping for a fixed time.
  The tests use a small `waitUntil(stream:timeoutMs:predicate:)` helper
  ([helpers.swift](Tests/miniTCATests/helpers.swift)).
- There is no "all effects finished" signal. To check that something did *not*
  happen, send a later action as a barrier and wait for its result.

## Reference

### `Store<State, Action, Environment>`

```swift
public final actor Store<State: Equatable & Sendable, Action: Sendable, Environment: Sendable> {
    public typealias Reducer = @Sendable (State, Action, Environment) -> State
    public typealias Effect = AsyncStream<Action>
    public typealias Middleware = @Sendable (State, Action, Environment) async -> Effect
    public typealias Logger = @Sendable (Action, State) -> Void

    public init(
        state: State,
        reducers: [Reducer],
        middlewares: [Middleware],
        env: Environment,
        logger: Logger? = nil
    )

    public nonisolated func send(_ action: Action)
    public func stateStream() -> AsyncStream<State>
}
```

- **Reducers** are pure. They may read values from the environment (a constant,
  a flag); calling its effects (clocks, network, `async` work) belongs in a
  middleware.
- **Middlewares** return their follow-up actions as a stream. Return `.none`
  when there are none.

### `AsyncStream` helpers

| Helper | Yields | Notes |
|--------|--------|-------|
| `.none` | nothing | finishes at once |
| `.just(x)` | `x` | |
| `.seq([x, y])` | `x`, `y` | in order |
| `stream.map(f)` | `f` of each element | returns `AsyncStream`; takes precedence over `AsyncSequence.map`; reads the source eagerly in its own task |
| `.merge([s1, s2])`, `.merge(s1, s2, …)` | elements of all parts | interleaved as they arrive; order kept within one part; finishes when all parts finish |

```swift
let one: AsyncStream<AppAction> = .just(.increment)
let both: AsyncStream<AppAction> = .merge(.just(.increment), .just(.decrement))
let doubled: AsyncStream<Int> = AsyncStream<Int>.just(21).map { $0 * 2 }
```
