import Foundation

// MARK: - Store
public final actor Store<State: Equatable & Sendable, Action: Sendable, Environment: Sendable> {
    public typealias Reducer = @Sendable (State, Action) -> State
    public typealias Effect = AsyncStream<Action>
    public typealias Middleware = @Sendable (State, Action, Environment) async -> Effect

    public typealias StateLogger = @Sendable (State) -> Void
    public typealias ActionLogger = @Sendable (Action) -> Void

    private var _state: State
    private let reducers: [Reducer]
    private let middlewares: [Middleware]
    private let env: Environment
    private let logger: (StateLogger, ActionLogger)?

    private let (_actions, actionsContinuation) = AsyncStream.makeStream(of: Action.self, bufferingPolicy: .unbounded)
    private var subscriberContinuations: [UUID: AsyncStream<State>.Continuation] = [:]

    public init(state: State, reducers: [Reducer], middlewares: [Middleware], env: Environment, logger: (StateLogger, ActionLogger)? = nil) {
        _state = state
        self.reducers = reducers
        self.middlewares = middlewares
        self.env = env
        self.logger = logger

        // weak: the store must be able to die; deinit finishes `actions` and ends this loop
        let actions = _actions
        Task { [weak self] in
            for await action in actions {
                await self?.process(action)
            }
        }
    }

    public func send(_ action: Action) {
        actionsContinuation.yield(action)
    }

    public func stateStream() -> AsyncStream<State> {
        let (stream, continuation) = AsyncStream<State>.makeStream()
        let id = addSubscriber(continuation)
        continuation.onTermination = { @Sendable [weak self] _ in
            Task { await self?.removeSubscriber(id) }
        }
        continuation.yield(_state)
        return stream
    }

    private func addSubscriber(_ continuation: AsyncStream<State>.Continuation) -> UUID {
        let id = UUID()
        subscriberContinuations[id] = continuation
        return id
    }

    private func removeSubscriber(_ id: UUID) {
        subscriberContinuations[id] = nil
    }

    private func yieldState() {
        for (_, continuation) in subscriberContinuations {
            continuation.yield(_state)
        }
    }

    private func process(_ action: Action) {
        // reduce state and collect effects
        let newState = reducers.reduce(_state) { state, reducer in
            reducer(state, action)
        }

        // log state and action if logger is provided
        if let logger = logger {
            logger.1(action)
            logger.0(newState)
        }

        // update state to all consumers
        // only if changed
        let changed = newState != _state
        _state = newState
        if changed {
            yieldState()
        }

        // handle effects; tasks capture the continuation, not the store,
        // so a running effect does not keep a dead store alive
        let (env, continuation) = (env, actionsContinuation)
        for middleware in middlewares {
            Task {
                for await action in await middleware(newState, action, env) {
                    continuation.yield(action)
                }
            }
        }
    }

    deinit {
        actionsContinuation.finish()
        for (_, stateContinuation) in subscriberContinuations {
            stateContinuation.finish()
        }
        subscriberContinuations.removeAll()
    }
}

// MARK: Some syntax sugar
public extension AsyncStream {
    static var none: AsyncStream<Element> {
        AsyncStream<Element> { continuation in
            continuation.finish()
        }
    }

    static func just<T: Sendable>(_ element: T) -> AsyncStream<T> {
        AsyncStream<T> { continuation in
            continuation.yield(element)
            continuation.finish()
        }
    }

    static func seq<T: Sendable>(_ elements: [T]) -> AsyncStream<T> {
        AsyncStream<T> { continuation in
            for element in elements {
                continuation.yield(element)
            }
            continuation.finish()
        }
    }
}

// MARK: - Async map
public extension AsyncStream {
    func map<Transformed: Sendable>(
        _ transform: @escaping @Sendable (Element) -> Transformed
    ) -> AsyncStream<Transformed> where Element: Sendable {
        AsyncStream<Transformed> { continuation in
            let task = Task {
                for await element in self {
                    continuation.yield(transform(element))
                }
                continuation.finish()
            }
            continuation.onTermination = { _ in
                task.cancel()
            }
        }
    }

    func map<Transformed>(
        _ transform: @escaping @Sendable (Element) async -> Transformed
    ) -> AsyncStream<Transformed> where Element: Sendable {
        AsyncStream<Transformed> { continuation in
            let task = Task {
                for await element in self {
                    continuation.yield(await transform(element))
                }
                continuation.finish()
            }
            continuation.onTermination = { _ in
                task.cancel()
            }
        }
    }
}

// MARK: - Async merge several streams
public extension AsyncStream where Element: Sendable {
    static func merge(_ parts: [AsyncStream<Element>]) -> AsyncStream<Element> {
        guard !parts.isEmpty else {
            return AsyncStream { continuation in
                continuation.finish()
            }
        }
        return AsyncStream { continuation in
            let runner = Task {
                await withTaskGroup(of: Void.self) { group in
                    for part in parts {
                        group.addTask {
                            for await item in part {
                                continuation.yield(item)
                            }
                        }
                    }
                }
                continuation.finish()
            }
            continuation.onTermination = { _ in
                runner.cancel()
            }
        }
    }

    static func merge(
        _ first: AsyncStream<Element>,
        _ second: AsyncStream<Element>,
        _ rest: AsyncStream<Element>...
    ) -> AsyncStream<Element> {
        merge([first, second] + rest)
    }
}
