# Modules

An optional layer on top of [`Store`](STORE.md) for apps with many features.
Each feature is a `Module` with its own state, actions and dependencies; it
never sees the global types. `ModuleRegistry` mounts modules into one global
store.

Contents: [Explanation](#explanation) · [How-to](#how-to) · [Reference](#reference)

## Explanation

### How a module plugs in

A module is registered with three adapters:

- a **key path** to its slice of the global state;
- a **`ActionRoute`** that picks the global actions it handles (`extract`) and
  wraps its follow-up actions back (`embed`);
- **`makeDeps`**, which builds its dependencies from the store's environment
  and the global state.

```mermaid
flowchart LR
    accTitle: How a module plugs into the global store
    accDescr: For each global action, the module's extract decides whether it cares. If so, in the reducer path deps are built, the local reducer runs and the result is written back. In the middleware path, which runs after all reducers, deps are built again, the local middleware runs and its actions are mapped through embed into the store's queue.

    GA(["global action"]) --> EX{"extract"}
    EX -- "nil" --> SKIP["module skipped:<br/>state unchanged, no effects"]

    subgraph R["reducer path: sync, in registration order"]
        direction TB
        D1["makeDeps(env, global state so far)"] --> LR["module.reduce(local, action, deps)"]
        LR --> WB["write back through key path"]
    end

    subgraph M["middleware path: own task, after all reducers"]
        direction TB
        D2["makeDeps(env, final global state)"] --> LM["module.middleware(local, action, deps)"]
        LM --> EM["map(embed)"]
    end

    EX -- "local action" --> D1
    EX -- "local action (extract runs again)" --> D2
    EM --> Q[["store's action queue"]]
```

### One global action, several modules

`extract` may accept another module's action and translate it into a local
one. That is how modules react to each other: the reaction is declared in the
route of the module that reacts, and the action is **not re-sent**. Every module
that extracts it handles it in the same pass.

Example from the [test app](Tests/miniTCATests/test_app.swift), where Counter
adds `byInc + 42` and Toggle turns on when the counter becomes a multiple of 3
(Counter's own `.persisted` follow-up and Worker omitted):

```mermaid
sequenceDiagram
    accTitle: A counter action also routed to the toggle module
    accDescr: counter increment is extracted by Counter as its own action and by Toggle as checkTurnOn; both reducers run in one pass and the state is published once; Toggle's middleware sees the post-reducer counter value and sends set true, which Counter extracts as reset.
    autonumber
    participant Q as Action queue
    participant C as Counter
    participant T as Toggle

    Q->>C: .counter(.increment(byInc: 3))
    Note over C: extract → .increment(byInc: 3)<br/>reduce: value 0 → 45
    Q->>T: same action, same pass
    Note over T: extract → .checkTurnOn<br/>reduce: no change
    Note over Q,T: state published once for the whole pass
    Note over T: after the pass, the store starts<br/>middleware(.checkTurnOn), deps.counterValue = 45
    T-)Q: 45 % 3 == 0 → .toggle(.set(true))
    Q->>C: extract → .reset: value = 0
    Q->>T: extract → .set(true): isOn = true
```

Only follow-ups such as `.toggle(.set(true))` go back through the queue; the
routed action itself is never sent again.

### What runs when

For every global action, for every registered module:

- **`extract` runs twice:** once in the reducer path, once in the middleware
  path. Keep it a pure `switch`.
- **`makeDeps` runs twice when `extract` accepts the action**, and sees two
  different states:
  - in the reducer path, the global state as the previous reducers left it.
    Reducers run in registration order, so a later module sees what earlier
    modules wrote for this action;
  - in the middleware path, the final state after all reducers. Every module
    sees the same one.
- **Registration order is part of the semantics.** Register a module after the
  modules whose output its reducer-side deps read. Like `CombineReducers` in
  TCA.

Both reducers and middlewares get the environment the `Store` was created with.

## How-to

### Register a module

```swift
import miniTCA

struct CounterModule: Module {
    struct State: Equatable { var value = 0 }
    enum Action { case increment, reset }
    struct Deps { var step: Int }

    func reduce(_ state: State, action: Action, deps: Deps) -> State {
        var next = state
        switch action {
        case .increment: next.value += deps.step
        case .reset: next.value = 0
        }
        return next
    }

    func middleware(_ state: State, action: Action, deps: Deps) async -> AsyncStream<Action> {
        .none
    }
}

struct AppState: Equatable { var counter = CounterModule.State() }
enum AppAction { case counter(CounterModule.Action) }
struct AppEnv { var step = 1 }

func makeStore() -> Store<AppState, AppAction, AppEnv> {
    let registry = ModuleRegistry<AppState, AppAction, AppEnv>()
    registry.register(
        CounterModule(),
        state: \.counter,
        action: ActionRoute(
            extract: { if case let .counter(action) = $0 { action } else { nil } },
            embed: { .counter($0) }
        ),
        makeDeps: { env, _ in CounterModule.Deps(step: env.step) }
    )
    return Store(
        state: AppState(),
        reducers: registry.makeReducers(),
        middlewares: registry.makeMiddlewares(),
        env: AppEnv()
    )
}
```

A complete app with three modules that react to each other is in
[test_app.swift](Tests/miniTCATests/test_app.swift); the tests next to it
exercise every route.

### Guidelines

- Match only the foreign actions the module really reacts to; list them in its
  route, next to its own case.
- Keep `makeDeps` cheap and free of side effects: it may run twice per action.
- Put asynchronous work and follow-up actions in `middleware`, never in
  `reduce`.

## Reference

```swift
public protocol Module: Sendable {
    associatedtype ModuleState: Sendable & Equatable
    associatedtype ModuleAction: Sendable
    associatedtype ModuleDeps: Sendable

    func reduce(_ state: ModuleState, action: ModuleAction, deps: ModuleDeps) -> ModuleState
    func middleware(_ state: ModuleState, action: ModuleAction, deps: ModuleDeps) async -> AsyncStream<ModuleAction>
}

public struct ActionRoute<GlobalAction, LocalAction>: Sendable {
    public let extract: @Sendable (GlobalAction) -> LocalAction?
    public let embed: @Sendable (LocalAction) -> GlobalAction
    public init(extract: @Sendable @escaping (GlobalAction) -> LocalAction?, embed: @Sendable @escaping (LocalAction) -> GlobalAction)
}

public final class ModuleRegistry<GlobalState, GlobalAction: Sendable, GlobalEnv: Sendable> {
    public init()

    public func register<F: Module>(
        _ module: F,
        state: any WritableKeyPath<GlobalState, F.ModuleState> & Sendable,
        action: ActionRoute<GlobalAction, F.ModuleAction>,
        makeDeps: @Sendable @escaping (GlobalEnv, GlobalState) -> F.ModuleDeps
    )

    public func makeReducers() -> [@Sendable (GlobalState, GlobalAction, GlobalEnv) -> GlobalState]
    public func makeMiddlewares() -> [@Sendable (GlobalState, GlobalAction, GlobalEnv) async -> AsyncStream<GlobalAction>]
}
```
