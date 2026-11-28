// MARK: - Public API

/// A feature with its own state, actions and dependencies, unaware of the app it lives in.
///
/// A module never sees the global types. ``ModuleRegistry`` adapts it: it carves the module's
/// state out of the global state, routes global actions to it and builds its dependencies.
public protocol Module: Sendable {
    /// The slice of global state this module owns.
    associatedtype ModuleState: Sendable & Equatable
    /// The actions this module understands.
    associatedtype ModuleAction: Sendable
    /// What the module needs from the outside world, built by `makeDeps` before each `reduce` and `middleware` call.
    associatedtype ModuleDeps: Sendable

    /// Returns the next state for `action`. Synchronous and pure: read values from `deps`,
    /// but leave effects to ``middleware(_:action:deps:)``.
    func reduce(_ state: ModuleState, action: ModuleAction, deps: ModuleDeps) -> ModuleState

    /// Runs the effects of `action` and returns the module's follow-up actions.
    ///
    /// `state` is the module's slice after all reducers have handled `action`.
    /// Return `.none` when there is nothing to send.
    func middleware(_ state: ModuleState, action: ModuleAction, deps: ModuleDeps) async -> AsyncStream<ModuleAction>
}

/// A module's action route: which global actions reach it, and how its own actions go back.
///
/// `extract` decides which global actions a module handles; it may also translate a foreign
/// action into a local one. `embed` wraps the module's follow-up actions back into the global type.
/// The two need not be inverses: `embed(extract(a))` is not `a` for a translated foreign action.
public struct ActionRoute<GlobalAction, LocalAction>: Sendable {
    /// Returns the module's action for a global one, or `nil` when the module should ignore it.
    public let extract: @Sendable (GlobalAction) -> LocalAction?
    /// Wraps one of the module's actions into a global one.
    public let embed: @Sendable (LocalAction) -> GlobalAction

    /// Creates a route from its two directions.
    public init(extract: @Sendable @escaping (GlobalAction) -> LocalAction?, embed: @Sendable @escaping (LocalAction) -> GlobalAction) {
        self.extract = extract
        self.embed = embed
    }
}

/// Collects modules and turns them into the reducers and middlewares a ``Store`` runs.
///
/// Build it once at startup, then pass ``makeReducers()`` and ``makeMiddlewares()`` to the
/// store. The registry is not `Sendable`: it is a builder, not something to share.
public final class ModuleRegistry<GlobalState, GlobalAction: Sendable, GlobalEnv: Sendable> {
    private var list: [AnyModule<GlobalState, GlobalAction, GlobalEnv>] = []

    /// Creates an empty registry.
    public init() {}

    /// Adds `module`, mounted at `state` and reached through `action`.
    ///
    /// Registration order is reducer order: a reducer works on the state the previous one
    /// returned, so `makeDeps` of a later module sees what earlier modules wrote for the
    /// current action. In the middleware path every `makeDeps` sees the same final state.
    ///
    /// For every global action that `action.extract` accepts, `makeDeps` runs twice:
    /// once before `reduce`, once before `middleware`. Keep it cheap and free of side effects.
    ///
    /// - Parameters:
    ///   - module: The feature to add.
    ///   - state: Where the module's state lives in the global state.
    ///   - action: Which global actions reach the module, and how its actions go back.
    ///   - makeDeps: Builds the module's dependencies from the store's environment and state.
    public func register<F: Module>(
        _ module: F,
        state: any WritableKeyPath<GlobalState, F.ModuleState> & Sendable,
        action: ActionRoute<GlobalAction, F.ModuleAction>,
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

    /// One reducer per registered module, in registration order, for ``Store/init(state:reducers:middlewares:env:logger:)``.
    public func makeReducers() -> [@Sendable (GlobalState, GlobalAction, GlobalEnv) -> GlobalState] {
        list.map { $0.reduce }
    }

    /// One middleware per registered module, for ``Store/init(state:reducers:middlewares:env:logger:)``.
    public func makeMiddlewares() -> [@Sendable (GlobalState, GlobalAction, GlobalEnv) async -> AsyncStream<GlobalAction>] {
        list.map { $0.middleware }
    }
}

// MARK: - Internal
struct AnyModule<GlobalState, GlobalAction: Sendable, GlobalEnv: Sendable> {
    let reduce: @Sendable (GlobalState, GlobalAction, GlobalEnv) -> GlobalState
    let middleware: @Sendable (GlobalState, GlobalAction, GlobalEnv) async -> AsyncStream<GlobalAction>

    init<SomeModule, LocalState, LocalAction, LocalDeps>(
        _ module: SomeModule,
        state: any WritableKeyPath<GlobalState, LocalState> & Sendable,
        action: ActionRoute<GlobalAction, LocalAction>,
        makeDeps: @Sendable @escaping (GlobalEnv, GlobalState) -> LocalDeps
    )
    where
        SomeModule: Module,
        SomeModule.ModuleState == LocalState,
        SomeModule.ModuleAction == LocalAction,
        SomeModule.ModuleDeps == LocalDeps
    // swiftlint:disable:next opening_brace
    {
        reduce = { globalState, globalAction, globalEnv in
            guard let localAction = action.extract(globalAction) else { return globalState }
            let localState = globalState[keyPath: state]
            let deps = makeDeps(globalEnv, globalState)
            let nextLocal = module.reduce(localState, action: localAction, deps: deps)
            var newGlobal = globalState
            newGlobal[keyPath: state] = nextLocal
            return newGlobal
        }

        middleware = { globalState, globalAction, globalEnv in
            guard let localAction = action.extract(globalAction) else { return .none }
            let moduleDeps = makeDeps(globalEnv, globalState)
            let localState = globalState[keyPath: state]
            let stream = await module.middleware(localState, action: localAction, deps: moduleDeps)
            return stream.map(action.embed)
        }
    }
}
