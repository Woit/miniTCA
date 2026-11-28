//
import Foundation

// This is a test application demonstrating the usage of miniTCA.
// It includes three modules: Counter, Toggle, and Worker, each with its own state,
// actions, and dependencies. The modules interact with each other through a global store.
import miniTCA

// MARK: - Module 1: Counter
struct CounterModule: Module {
    struct State: Equatable {
        var value: Int
    }

    enum Action {
        case increment(byInc: Int)
        case reset
        case persisted
    }

    struct Deps {
        var someOuterPersistentValue: Int
    }

    var reduce: @Sendable (State, Action, Deps) -> State {
        { state, action, deps in
            var newState = state
            switch action {
            case let .increment(byInc: delta):
                newState.value += delta + deps.someOuterPersistentValue

            case .reset:
                newState.value = 0

            case .persisted:
                break
            }
            return newState
        }
    }

    var middleware: @Sendable (State, Action, Deps) async -> AsyncStream<Action> {
        { _, action, _ in
            switch action {
            case .increment, .reset:
                // let value = state.value
                // print("Persisting value: \(value)")
                return .just(.persisted)

            case .persisted:
                return .none
            }
        }
    }
}

// MARK: - Module 2: Toggle
struct ToggleModule: Module {
    struct State: Equatable {
        var isOn: Bool
    }

    enum Action {
        case set(Bool)
        case checkTurnOn
    }

    struct Deps {
        var now: @Sendable () -> Date
        var counterValue: Int
    }

    var reduce: @Sendable (State, Action, Deps) -> State {
        { state, action, _ in
            var newState = state
            switch action {
            case let .set(flag):
                newState.isOn = flag

            case .checkTurnOn:
                break
            }
            return newState
        }
    }

    var middleware: @Sendable (State, Action, Deps) async -> AsyncStream<Action> {
        { _, action, deps in
            switch action {
            case .checkTurnOn:
                // deps are built from the post-reducer state: the increment is already in
                let maybeTurnOn = deps.counterValue % 3 == 0
                if maybeTurnOn {
                    return .just(.set(true))
                } else {
                    return .none
                }

            case .set:
                return .none
            }
        }
    }
}

// MARK: - Module 3: Worker
struct WorkerModule: Module {
    struct State: Equatable {
        var processed: [String]
    }

    enum Action {
        case process(String)
        case processed(String)
    }

    struct Deps {
        var process: @Sendable (String) async -> String
    }

    var reduce: @Sendable (State, Action, Deps) -> State {
        { state, action, _ in
            var newState = state
            switch action {
            case let .processed(text):
                newState.processed.append(text)

            case .process:
                break
            }
            return newState
        }
    }

    var middleware: @Sendable (State, Action, Deps) async -> AsyncStream<Action> {
        { _, action, env in
            switch action {
            case let .process(text):
                let output = await env.process(text)
                return .just(.processed(output))

            case .processed:
                return .none
            }
        }
    }
}

// MARK: - Global State and Action
struct AppState: Equatable {
    var counter: CounterModule.State
    var toggle: ToggleModule.State
    var worker: WorkerModule.State

    init() {
        counter = CounterModule.State(value: 0)
        toggle = ToggleModule.State(isOn: false)
        worker = WorkerModule.State(processed: [])
    }
}

enum AppAction {
    case counter(CounterModule.Action)
    case toggle(ToggleModule.Action)
    case worker(WorkerModule.Action)
}

struct AppEnv {
    var someGlobalInt: Int = 42
    var now: @Sendable () -> Date = { .now }
    var process: @Sendable (String) async -> String = { text in
        text
    }
}

func makeStore() -> miniTCA.Store<AppState, AppAction, AppEnv> {
    let appEnv = AppEnv()
    let registry = ModuleRegistry<AppState, AppAction, AppEnv>()

    registry.register(
        CounterModule(),
        state: \.counter,
        action: .init {
            switch $0 {
            case let .counter(value):
                value

            case .toggle(.set(true)):
                .reset

            default:
                nil
            }
        } embed: {
            .counter($0)
        },
        makeDeps: { env, _ in
            CounterModule.Deps(someOuterPersistentValue: env.someGlobalInt)
        }
    )

    registry.register(
        ToggleModule(),
        state: \.toggle,
        action: .init {
            switch $0 {
            case let .toggle(value):
                value

            case .counter(.increment):
                .checkTurnOn

            default:
                nil
            }
        } embed: {
            .toggle($0)
        },
        makeDeps: { env, state in
            ToggleModule.Deps(
                now: env.now,
                counterValue: state.counter.value
            )
        }
    )

    registry.register(
        WorkerModule(),
        state: \.worker,
        action: .init {
            switch $0 {
            case let .worker(value):
                value

            case .toggle(.set(true)):
                .process("boot")

            case .counter(.reset):
                .process("reset")

            default:
                nil
            }
        } embed: {
            .worker($0)
        },
        makeDeps: { env, _ in
            WorkerModule.Deps(process: env.process)
        }
    )

    let reducers = registry.makeReducers()
    let middlewares = registry.makeMiddlewares()

    return Store(
        state: AppState(),
        reducers: reducers,
        middlewares: middlewares,
        env: appEnv,
        logger: nil
    )
}
