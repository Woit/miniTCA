# Module Tooling

This document covers the optional tooling for wiring local modules into the global
`Store`.

- `Module` — local contract for state, action, dependencies, reducer and
  middleware.
- `CasePath` — extracts a local action from a global action and embeds local
  follow-up actions back into the global action enum.
- `AnyModule` — type-erased adapter that connects a local module to the global
  store.
- `ModuleRegistry` — collects modules and produces Store-ready reducers and
  middlewares.

## Module

```swift
public protocol Module: Sendable {
    associatedtype ModuleState: Sendable & Equatable
    associatedtype ModuleAction: Sendable
    associatedtype ModuleDeps: Sendable

    var reduce: @Sendable (
        ModuleState,
        ModuleAction,
        ModuleDeps
    ) -> ModuleState { get }

    var middleware: @Sendable (
        ModuleState,
        ModuleAction,
        ModuleDeps
    ) async -> AsyncStream<ModuleAction> { get }
}
```

The reducer is pure and synchronous. The middleware receives the post-reducer
state snapshot and may emit local follow-up actions.

## CasePath

`CasePath` is the only action routing primitive:

```swift
public struct CasePath<Root, Value>: Sendable {
    public let extract: @Sendable (Root) -> Value?
    public let embed: @Sendable (Value) -> Root
}
```

`extract` may handle both the module's own global case and selected foreign
global actions. That means cross-module reactions are described in one place:
the module's action route.

```swift
let toggleRoute = CasePath<AppAction, ToggleAction>(
    extract: { action in
        switch action {
        case let .toggle(value):
            value

        case .counter(.increment):
            .checkTurnOn

        default:
            nil
        }
    },
    embed: { localAction in
        .toggle(localAction)
    }
)
```

The rule is simple:

```text
GlobalAction -> CasePath.extract -> LocalAction? -> local reducer/middleware
Local middleware output -> CasePath.embed -> GlobalAction
```

## AnyModule

`AnyModule` adapts a local module to the global store by:

- pulling local state through `WritableKeyPath<GlobalState, LocalState>`;
- mapping global actions to local actions through `CasePath.extract`;
- injecting dependencies through `makeDeps(GlobalEnv, GlobalState)`;
- embedding local middleware emissions through `CasePath.embed`.

The core behavior is equivalent to:

```swift
guard let localAction = route.extract(globalAction) else {
    return globalState
}

let localState = globalState[keyPath: stateKeyPath]
let deps = makeDeps(globalEnv, globalState)
let nextLocalState = module.reduce(localState, localAction, deps)
```

For middleware output:

```swift
let stream = await module.middleware(localState, localAction, deps)
return stream.map(route.embed)
```

## ModuleRegistry

```swift
public final class ModuleRegistry<GlobalState, GlobalAction: Sendable, GlobalEnv: Sendable> {
    public init()

    public func register<F: Module>(
        _ module: F,
        state: any WritableKeyPath<GlobalState, F.ModuleState> & Sendable,
        action: CasePath<GlobalAction, F.ModuleAction>,
        makeDeps: @Sendable @escaping (GlobalEnv, GlobalState) -> F.ModuleDeps
    )

    public func makeReducers(
    ) -> [@Sendable (GlobalState, GlobalAction, GlobalEnv) -> GlobalState]

    public func makeMiddlewares(
    ) -> [@Sendable (GlobalState, GlobalAction, GlobalEnv) async -> AsyncStream<GlobalAction>]
}
```

## Semantics

Reducers for all registered modules run before middlewares for the current
global action. Therefore a module middleware sees the post-reducer global state
snapshot when `makeDeps` is called.

Reducers run in registration order, each on the state the previous one
returned. So in the reducer path `makeDeps` of a later module sees what earlier
modules wrote for this action; in the middleware path every `makeDeps` sees the
same final state. Like `CombineReducers` in TCA, order is part of the
semantics: register a module after the ones whose output its deps read.

When a foreign global action is mapped by `CasePath.extract`, it is handled
directly by that module during the same store pass. It is not re-dispatched as a
separate global action. This keeps routing explicit and removes an extra queue
hop.

## Best practices

- Keep `makeDeps` O(1) and side-effect free. For every action its module
  extracts, it runs twice: once in the reducer path, once in the middleware path.
- Keep `CasePath.extract` explicit and colocated with the global action type or
  module registration.
- Match only the foreign actions the module really owns semantically.
- Use middleware output for asynchronous or follow-up local actions.
- Test through `stateStream()` with predicate waits instead of arbitrary sleeps.

## End-to-end example

```swift
public struct CounterState: Equatable, Sendable {
    public var value: Int
}

public enum CounterAction: Sendable {
    case increment(by: Int)
    case reset
}

public struct CounterDeps: Sendable {
    public var base: Int
}

public struct CounterModule: Module {
    public var reduce: @Sendable (CounterState, CounterAction, CounterDeps) -> CounterState {
        { state, action, deps in
            var next = state
            switch action {
            case let .increment(by: delta):
                next.value += delta + deps.base

            case .reset:
                next.value = 0
            }
            return next
        }
    }

    public var middleware: @Sendable (CounterState, CounterAction, CounterDeps) async -> AsyncStream<CounterAction> {
        { _, _, _ in
            .none
        }
    }
}

public struct ToggleState: Equatable, Sendable {
    public var isOn: Bool
}

public enum ToggleAction: Sendable {
    case set(Bool)
    case checkTurnOn
}

public struct ToggleDeps: Sendable {
    public var counterValue: Int
}

public struct ToggleModule: Module {
    public var reduce: @Sendable (ToggleState, ToggleAction, ToggleDeps) -> ToggleState {
        { state, action, _ in
            var next = state
            switch action {
            case let .set(flag):
                next.isOn = flag

            case .checkTurnOn:
                break
            }
            return next
        }
    }

    public var middleware: @Sendable (ToggleState, ToggleAction, ToggleDeps) async -> AsyncStream<ToggleAction> {
        { _, action, deps in
            switch action {
            case .checkTurnOn:
                // deps come from the post-reducer state: the increment is already in
                let shouldTurnOn = deps.counterValue % 3 == 0
                return shouldTurnOn ? .just(.set(true)) : .none

            case .set:
                return .none
            }
        }
    }
}

public struct AppState: Equatable, Sendable {
    public var counter: CounterState
    public var toggle: ToggleState
}

public enum AppAction: Sendable {
    case counter(CounterAction)
    case toggle(ToggleAction)
}

public struct AppEnv: Sendable {
    public var base: Int
}

public func makeStore() -> Store<AppState, AppAction, AppEnv> {
    let environment = AppEnv(base: 42)
    let registry = ModuleRegistry<AppState, AppAction, AppEnv>()

    registry.register(
        CounterModule(),
        state: \.counter,
        action: .init(
            extract: { action in
                switch action {
                case let .counter(value):
                    value

                case .toggle(.set(true)):
                    .reset

                default:
                    nil
                }
            },
            embed: { .counter($0) }
        ),
        makeDeps: { environment, _ in
            CounterDeps(base: environment.base)
        }
    )

    registry.register(
        ToggleModule(),
        state: \.toggle,
        action: .init(
            extract: { action in
                switch action {
                case let .toggle(value):
                    value

                case .counter(.increment):
                    .checkTurnOn

                default:
                    nil
                }
            },
            embed: { .toggle($0) }
        ),
        makeDeps: { _, state in
            ToggleDeps(counterValue: state.counter.value)
        }
    )

    return Store(
        state: AppState(
            counter: CounterState(value: 0),
            toggle: ToggleState(isOn: false)
        ),
        reducers: registry.makeReducers(),
        middlewares: registry.makeMiddlewares(),
        env: environment,
        logger: nil
    )
}
```
