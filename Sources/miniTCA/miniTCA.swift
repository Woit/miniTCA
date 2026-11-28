// MARK: - Store

/// Owns the state and processes actions one at a time.
///
/// For every action the store:
/// 1. runs all reducers synchronously, in order, each on the previous one's result;
/// 2. calls the logger, if any;
/// 3. publishes the new state to ``stateStream()`` subscribers, only if it changed;
/// 4. starts every middleware as its own task with the post-reducer state.
///    Actions a middleware emits go to the back of the same queue.
///
/// Middleware tasks run concurrently, in no particular order, and are never cancelled.
/// They hold no reference to the store: once the last reference is gone the store is
/// released, queued actions are dropped and every state stream finishes.
///
/// ```swift
/// let store = Store<Int, Int, Void>(
///     state: 0,
///     reducers: [{ state, action, _ in state + action }],
///     middlewares: [],
///     env: ()
/// )
/// let states = await store.stateStream()
/// store.send(2)
/// for await state in states {
///     print(state) // 0, then 2
///     if state == 2 { break }
/// }
/// ```
public final actor Store<State: Equatable & Sendable, Action: Sendable, Environment: Sendable> {
    /// Returns the next state for an action. Synchronous and pure: read values from the
    /// environment, but leave effects to a ``Middleware``.
    public typealias Reducer = @Sendable (State, Action, Environment) -> State
    /// The follow-up actions of a middleware. Finish it when there is nothing more to send.
    public typealias Effect = AsyncStream<Action>
    /// Runs the effects of an action, given the state after all reducers, and returns
    /// follow-up actions. Return `.none` when there are none.
    public typealias Middleware = @Sendable (State, Action, Environment) async -> Effect

    /// Called once for every processed action with the post-reducer state, even if it did not change.
    public typealias Logger = @Sendable (Action, State) -> Void

    private var _state: State
    private let reducers: [Reducer]
    private let middlewares: [Middleware]
    private let env: Environment
    private let logger: Logger?

    private let (_actions, actionsContinuation) = AsyncStream.makeStream(of: Action.self, bufferingPolicy: .unbounded)
    private var subscriberContinuations: [Int: AsyncStream<State>.Continuation] = [:]
    private var nextSubscriberID = 0

    /// Creates a store and starts processing actions.
    ///
    /// - Parameters:
    ///   - state: The initial state.
    ///   - reducers: Run in this order for every action.
    ///   - middlewares: Each runs as its own task for every action.
    ///   - env: Passed to every reducer and middleware.
    ///   - logger: Called for every processed action.
    public init(state: State, reducers: [Reducer], middlewares: [Middleware], env: Environment, logger: Logger? = nil) {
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

    /// Enqueues `action` and returns immediately, without waiting for it to be processed.
    ///
    /// Safe to call from any thread or task, including synchronous code; no `await` needed.
    /// Actions sent from one task are processed in the order they were sent.
    public nonisolated func send(_ action: Action) {
        actionsContinuation.yield(action)
    }

    /// A stream that yields the current state at once, then every state that differs from the previous one.
    ///
    /// Each call creates an independent subscription. The stream buffers without limit, so a slow
    /// consumer sees every intermediate state. It finishes when the store is released; cancel the
    /// iterating task to unsubscribe earlier.
    public func stateStream() -> AsyncStream<State> {
        let (stream, continuation) = AsyncStream<State>.makeStream()
        let id = addSubscriber(continuation)
        continuation.onTermination = { @Sendable [weak self] _ in
            Task { await self?.removeSubscriber(id) }
        }
        continuation.yield(_state)
        return stream
    }

    private func addSubscriber(_ continuation: AsyncStream<State>.Continuation) -> Int {
        let id = nextSubscriberID
        nextSubscriberID += 1
        subscriberContinuations[id] = continuation
        return id
    }

    private func removeSubscriber(_ id: Int) {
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
            reducer(state, action, self.env)
        }

        logger?(action, newState)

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
    /// A stream that finishes without yielding anything: a middleware with nothing to send.
    static var none: AsyncStream<Element> {
        AsyncStream<Element> { continuation in
            continuation.finish()
        }
    }

    /// A stream that yields `element` once and finishes.
    static func just(_ element: Element) -> AsyncStream<Element> where Element: Sendable {
        AsyncStream { continuation in
            continuation.yield(element)
            continuation.finish()
        }
    }

    /// A stream that yields `elements` in order and finishes.
    static func seq(_ elements: [Element]) -> AsyncStream<Element> where Element: Sendable {
        AsyncStream { continuation in
            for element in elements {
                continuation.yield(element)
            }
            continuation.finish()
        }
    }
}

// MARK: - Async map
public extension AsyncStream {
    /// A stream of `transform` applied to each element.
    ///
    /// Unlike `AsyncSequence.map`, this returns an `AsyncStream`, and being a method on
    /// `AsyncStream` it takes precedence over it. It starts its own task that reads this
    /// stream right away, buffering without limit; the task is cancelled when the result
    /// is no longer consumed.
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

    /// A stream of the async `transform` applied to each element, one at a time, in order.
    ///
    /// Same lifetime and buffering as the synchronous `map`.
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
    /// A stream of the elements of all `parts`, interleaved as they arrive.
    ///
    /// Order within one part is kept; order across parts is not. Finishes when every part has
    /// finished. Starts reading at once; stops when the result is no longer consumed.
    static func merge(_ parts: [AsyncStream<Element>]) -> AsyncStream<Element> {
        AsyncStream { continuation in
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

    /// The variadic form of `merge(_:)`.
    static func merge(
        _ first: AsyncStream<Element>,
        _ second: AsyncStream<Element>,
        _ rest: AsyncStream<Element>...
    ) -> AsyncStream<Element> {
        merge([first, second] + rest)
    }
}
