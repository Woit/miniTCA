import Foundation

// MARK: - Public API
public protocol Module: Sendable {
    associatedtype ModuleState: Sendable & Equatable
    associatedtype ModuleAction: Sendable
    associatedtype ModuleDeps: Sendable

    var reduce: @Sendable (ModuleState, ModuleAction, ModuleDeps) -> ModuleState { get }
    var middleware: @Sendable (ModuleState, ModuleAction, ModuleDeps) async -> AsyncStream<ModuleAction> { get }
}

public struct CasePath<Root, Value>: Sendable {
    public let extract: @Sendable (Root) -> Value?
    public let embed: @Sendable (Value) -> Root

    public init(extract: @Sendable @escaping (Root) -> Value?, embed: @Sendable @escaping (Value) -> Root) {
        self.extract = extract
        self.embed = embed
    }
}

public final class ModuleRegistry<GlobalState, GlobalAction: Sendable, GlobalEnv: Sendable> {
    private var list: [AnyModule<GlobalState, GlobalAction, GlobalEnv>] = []
    public init() {}

    public func register<F: Module>(
        _ module: F,
        state: WritableKeyPath<GlobalState, F.ModuleState>,
        action: CasePath<GlobalAction, F.ModuleAction>,
        makeDeps: @Sendable @escaping (GlobalEnv, GlobalState) -> F.ModuleDeps
    ) {
        let anyModule = AnyModule(
            module,
            state: state,
            action: action,
            makeDeps: makeDeps
        )
        list.append(anyModule)
    }

    public func makeReducers(_ env: GlobalEnv) -> [@Sendable (GlobalState, GlobalAction) -> GlobalState] {
        list.map { module in
            { state, action in
                module.reduce(state, action, env)
            }
        }
    }

    public func makeMiddlewares() -> [@Sendable (GlobalState, GlobalAction, GlobalEnv) async -> AsyncStream<GlobalAction>] {
        list.map { $0.middleware }
    }
}

// MARK: - Internal
struct UncheckedWritableKeyPath<Root, Value>: @unchecked Sendable {
    let raw: WritableKeyPath<Root, Value>
    init(_ raw: WritableKeyPath<Root, Value>) {
        self.raw = raw
    }
}

struct AnyModule<GlobalState, GlobalAction: Sendable, GlobalEnv: Sendable> {
    let reduce: @Sendable (GlobalState, GlobalAction, GlobalEnv) -> GlobalState
    let middleware: @Sendable (GlobalState, GlobalAction, GlobalEnv) async -> AsyncStream<GlobalAction>

    init<SomeModule, LocalState, LocalAction, LocalDeps>(
        _ module: SomeModule,
        state: WritableKeyPath<GlobalState, LocalState>,
        action: CasePath<GlobalAction, LocalAction>,
        makeDeps: @Sendable @escaping (GlobalEnv, GlobalState) -> LocalDeps
    ) where
        SomeModule: Module,
        SomeModule.ModuleState == LocalState,
        SomeModule.ModuleAction == LocalAction,
        SomeModule.ModuleDeps == LocalDeps
    // swiftlint:disable:next opening_brace
    {
        let box = UncheckedWritableKeyPath(state)

        reduce = { globalState, globalAction, globalEnv in
            guard let localAction = action.extract(globalAction) else { return globalState }
            let localState = globalState[keyPath: box.raw]
            let deps = makeDeps(globalEnv, globalState)
            let nextLocal = module.reduce(localState, localAction, deps)
            var newGlobal = globalState
            newGlobal[keyPath: box.raw] = nextLocal
            return newGlobal
        }

        middleware = { globalState, globalAction, globalEnv in
            guard let localAction = action.extract(globalAction) else { return .none }
            let moduleDeps = makeDeps(globalEnv, globalState)
            let localState = globalState[keyPath: box.raw]
            let stream = await module.middleware(localState, localAction, moduleDeps)
            return stream.map(action.embed)
        }
    }
}
