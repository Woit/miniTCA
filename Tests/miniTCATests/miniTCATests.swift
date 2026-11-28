import Foundation
import Testing
@testable import miniTCA

@Test
func stateStream_EmitsInitialSnapshotOnSubscribe() async {
    let store = makeStore()
    let states = await store.stateStream()

    let initial = await waitUntil(
        stream: states,
        timeoutMs: 200
    ) { state in
        state.counter.value == 0
            && state.toggle.isOn == false
            && state.worker.processed.isEmpty
    }

    #expect(initial != nil)
}

@Test
func counter_IncrementsAndPersistsState() async {
    let store = makeStore()
    let states = await store.stateStream()

    store.send(.counter(.increment(byInc: 1)))

    let updated = await waitUntil(
        stream: states,
        timeoutMs: 800
    ) { state in
        state.counter.value == 43
            && state.toggle.isOn == false
            && state.worker.processed.isEmpty
    }

    #expect(updated?.counter.value == 43)
    #expect(updated?.toggle.isOn == false)
    #expect(updated?.worker.processed.isEmpty == true)
}

@Test
func counter_ResetRoutesToWorkerReset() async {
    let store = makeStore()
    let states = await store.stateStream()

    store.send(.counter(.increment(byInc: 1)))
    _ = await waitUntil(
        stream: states,
        timeoutMs: 800
    ) { state in
        state.counter.value == 43
    }

    store.send(.counter(.reset))

    let reset = await waitUntil(
        stream: states,
        timeoutMs: 800
    ) { state in
        state.counter.value == 0
            && state.worker.processed.contains("reset")
    }

    #expect(reset?.counter.value == 0)
    #expect(reset?.worker.processed.contains("reset") == true)
}

@Test
func toggle_SetTrueRoutesToCounterResetAndWorkerBoot() async {
    let store = makeStore()
    let states = await store.stateStream()

    store.send(.counter(.increment(byInc: 1)))
    _ = await waitUntil(
        stream: states,
        timeoutMs: 800
    ) { state in
        state.counter.value == 43
    }

    store.send(.toggle(.set(true)))

    let routed = await waitUntil(
        stream: states,
        timeoutMs: 800
    ) { state in
        state.counter.value == 0
            && state.toggle.isOn == true
            && state.worker.processed.contains("boot")
    }

    #expect(routed?.counter.value == 0)
    #expect(routed?.toggle.isOn == true)
    #expect(routed?.worker.processed.contains("boot") == true)
}

@Test
func counterIncrement_CanRouteToToggleCheckTurnOn() async {
    let store = makeStore()
    let states = await store.stateStream()

    store.send(.counter(.increment(byInc: 3)))

    let final = await waitUntil(
        stream: states,
        timeoutMs: 1200
    ) { state in
        state.counter.value == 0
            && state.toggle.isOn == true
            && state.worker.processed.contains("boot")
    }

    #expect(final?.counter.value == 0)
    #expect(final?.toggle.isOn == true)
    #expect(final?.worker.processed.contains("boot") == true)
}

@Test
func counterIncrement_DoesNotRouteToToggleWhenCheckFails() async {
    let store = makeStore()
    let states = await store.stateStream()

    store.send(.counter(.increment(byInc: 1)))
    // barrier: by the time it is processed, Toggle's checkTurnOn effect has had its turn
    // ponytail: best-effort, the store has no "effects settled" signal
    store.send(.worker(.process("barrier")))

    let final = await waitUntil(
        stream: states,
        timeoutMs: 800
    ) { state in
        state.worker.processed.contains("barrier")
    }

    #expect(final?.counter.value == 43)
    #expect(final?.toggle.isOn == false)
    #expect(final?.worker.processed == ["barrier"])
}

@Test
func middleware_SeesPostReducerStateForRoutedAction() async {
    let store = makeStore()
    let states = await store.stateStream()

    store.send(.counter(.increment(byInc: 2)))

    let warmup = await waitUntil(
        stream: states,
        timeoutMs: 800
    ) { state in
        state.counter.value == 44 && state.toggle.isOn == false
    }

    #expect(warmup?.counter.value == 44)
    #expect(warmup?.toggle.isOn == false)

    // Counter adds byInc + someGlobalInt (42): 44 + 1 + 42 = 87, divisible by 3.
    // Toggle must read that post-reducer value as is; adding byInc again gives 88.
    store.send(.counter(.increment(byInc: 1)))

    let final = await waitUntil(
        stream: states,
        timeoutMs: 1200
    ) { state in
        state.counter.value == 0
            && state.toggle.isOn == true
            && state.worker.processed.contains("boot")
    }

    #expect(final?.counter.value == 0)
    #expect(final?.toggle.isOn == true)
    #expect(final?.worker.processed.contains("boot") == true)
}

@Test
func globalView_RecomputedForEachAction() async {
    let store = makeStore()
    let states = await store.stateStream()

    store.send(.counter(.increment(byInc: 2)))

    let afterCounter = await waitUntil(
        stream: states,
        timeoutMs: 800
    ) { state in
        state.counter.value == 44 && state.toggle.isOn == false
    }

    #expect(afterCounter?.counter.value == 44)

    // reset is not routed to Toggle, so only an explicit check can observe the new 0
    store.send(.counter(.reset))
    store.send(.toggle(.checkTurnOn))

    let final = await waitUntil(
        stream: states,
        timeoutMs: 1200
    ) { state in
        state.counter.value == 0
            && state.toggle.isOn == true
            && state.worker.processed.contains("boot")
    }

    #expect(final?.counter.value == 0)
    #expect(final?.toggle.isOn == true)
    #expect(final?.worker.processed.contains("boot") == true)
}

@Test
func worker_LocalActionDoesNotTriggerForeignRoutes() async {
    let store = makeStore()
    let states = await store.stateStream()

    store.send(.worker(.process("own")))

    let updated = await waitUntil(
        stream: states,
        timeoutMs: 800
    ) { state in
        state.worker.processed.contains("own")
    }

    #expect(updated?.worker.processed.contains("own") == true)
    #expect(updated?.worker.processed.contains("boot") == false)
    #expect(updated?.worker.processed.contains("reset") == false)
    #expect(updated?.counter.value == 0)
    #expect(updated?.toggle.isOn == false)
}

@Test
func noopAction_ProducesNoStateChange() async {
    let store = makeStore()
    var states = await store.stateStream().makeAsyncIterator()
    let initial = await states.next()

    // no-op first, then a real change: if the no-op emitted,
    // the next snapshot would equal the initial one
    store.send(.toggle(.set(false)))
    store.send(.counter(.increment(byInc: 1)))

    let next = await states.next()
    #expect(next != initial)
    #expect(next?.counter.value == 43)
}

@Test
func registration_OrderIsIrrelevantWhenDepsAreReadOnlyByMiddleware() async {
    let storeA = makeStore()
    let statesA = await storeA.stateStream()

    func makeStoreShuffled() -> Store<AppState, AppAction, AppEnv> {
        let env = AppEnv(
            someGlobalInt: 42,
            now: { .now },
            process: { $0 }
        )
        let registry = ModuleRegistry<AppState, AppAction, AppEnv>()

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

        return Store(
            state: AppState(),
            reducers: registry.makeReducers(),
            middlewares: registry.makeMiddlewares(),
            env: env,
            logger: nil
        )
    }

    let storeB = makeStoreShuffled()
    let statesB = await storeB.stateStream()

    storeA.send(.counter(.increment(byInc: 3)))
    storeB.send(.counter(.increment(byInc: 3)))

    let finalA = await waitUntil(
        stream: statesA,
        timeoutMs: 1200
    ) { state in
        state.counter.value == 0
            && state.toggle.isOn == true
            && state.worker.processed.contains("boot")
    }

    let finalB = await waitUntil(
        stream: statesB,
        timeoutMs: 1200
    ) { state in
        state.counter.value == 0
            && state.toggle.isOn == true
            && state.worker.processed.contains("boot")
    }

    #expect(finalA == finalB)
    #expect(finalA?.counter.value == 0)
    #expect(finalA?.toggle.isOn == true)
    #expect(finalA?.worker.processed.contains("boot") == true)
}

@Test
func repeatedRoutedGlobalAction_ReTriggersEffects() async {
    let store = makeStore()
    let states = await store.stateStream()

    store.send(.toggle(.set(true)))
    store.send(.toggle(.set(true)))

    let final = await waitUntil(
        stream: states,
        timeoutMs: 1200
    ) { state in
        state.toggle.isOn == true
            && state.counter.value == 0
            && state.worker.processed.filter { $0 == "boot" }.count == 2
    }

    #expect(final?.toggle.isOn == true)
    #expect(final?.counter.value == 0)
    #expect(final?.worker.processed.filter { $0 == "boot" }.count == 2)
}

@Test
func concurrency_BurstAcrossTasks_FinalStateSettles() async {
    let store = makeStore()
    let states = await store.stateStream()

    await withTaskGroup(of: Void.self) { group in
        group.addTask {
            for index in 0..<10 {
                store.send(.worker(.process("w\(index)")))
            }
        }
        group.addTask {
            for _ in 0..<5 {
                store.send(.toggle(.set(true)))
            }
        }
        group.addTask {
            for _ in 0..<5 {
                store.send(.counter(.reset))
            }
        }
    }

    let final = await waitUntil(
        stream: states,
        timeoutMs: 2000
    ) { state in
        let processed = state.worker.processed
        let workerCount = processed.filter { $0.hasPrefix("w") }.count
        let bootCount = processed.filter { $0 == "boot" }.count
        let resetCount = processed.filter { $0 == "reset" }.count

        return workerCount == 10
            && bootCount == 5
            && resetCount == 5
            && state.counter.value == 0
            && state.toggle.isOn == true
    }

    #expect(final?.worker.processed.filter { $0.hasPrefix("w") }.count == 10)
    #expect(final?.worker.processed.filter { $0 == "boot" }.count == 5)
    #expect(final?.worker.processed.filter { $0 == "reset" }.count == 5)
    #expect(final?.counter.value == 0)
    #expect(final?.toggle.isOn == true)
}

@Test
func store_IsReleasedWithLiveEffectAndSubscriber() async throws {
    weak var weakStore: Store<Int, Int, Void>?
    var states: AsyncStream<Int>?
    do {
        let store = Store<Int, Int, Void>(
            state: 0,
            reducers: [{ state, action, _ in state + action }],
            middlewares: [{ _, _, _ in AsyncStream { _ in } }],  // effect that never finishes
            env: ()
        )
        weakStore = store
        states = await store.stateStream()
        store.send(1)
    }
    try await Task.sleep(nanoseconds: 100_000_000)  // Duration needs macOS 13

    #expect(weakStore == nil)

    // the subscriber's stream must finish, not hang
    let subscription = states!
    let finished = await withTaskGroup(of: Bool.self) { group in
        group.addTask {
            for await _ in subscription {}
            return true
        }
        group.addTask {
            try? await Task.sleep(nanoseconds: 500_000_000)
            return false
        }
        let first = await group.next() ?? false
        group.cancelAll()
        return first
    }
    #expect(finished)
}

@Test
func moduleReducer_ReadsTheEnvironmentPassedToStore() async {
    // deps are the env itself, so the reducer writes whatever env it was given
    struct EnvEcho: Module {
        func reduce(_ state: Int, action: Int, deps env: Int) -> Int { env }
        func middleware(_ state: Int, action: Int, deps: Int) async -> AsyncStream<Int> { .none }
    }
    let registry = ModuleRegistry<Int, Int, Int>()
    registry.register(
        EnvEcho(),
        state: \.self,
        action: .init(extract: { $0 }, embed: { $0 }),
        makeDeps: { env, _ in env }
    )
    let store = Store(
        state: 0,
        reducers: registry.makeReducers(),
        middlewares: registry.makeMiddlewares(),
        env: 7
    )
    let states = await store.stateStream()

    store.send(1)

    let final = await waitUntil(
        stream: states,
        timeoutMs: 800
    ) { state in
        state == 7
    }

    #expect(final == 7)
}

@Test
func registration_OrderDecidesWhatReducerDepsSee() async {
    struct Pair: Equatable { var source = 0, copy = 0 }
    struct Writer: Module {
        func reduce(_ state: Int, action: Void, deps: Void) -> Int { 1 }
        func middleware(_ state: Int, action: Void, deps: Void) async -> AsyncStream<Void> { .none }
    }
    struct Copier: Module {
        func reduce(_ state: Int, action: Void, deps: Int) -> Int { deps }
        func middleware(_ state: Int, action: Void, deps: Int) async -> AsyncStream<Void> { .none }
    }
    func copied(writerFirst: Bool) async -> Int? {
        let registry = ModuleRegistry<Pair, Void, Void>()
        let route = ActionRoute<Void, Void>(extract: { $0 }, embed: { $0 })
        let registerWriter = {
            registry.register(Writer(), state: \.source, action: route, makeDeps: { _, _ in })
        }
        let registerCopier = {
            registry.register(Copier(), state: \.copy, action: route, makeDeps: { _, state in state.source })
        }
        if writerFirst {
            registerWriter()
            registerCopier()
        } else {
            registerCopier()
            registerWriter()
        }

        let store = Store(
            state: Pair(),
            reducers: registry.makeReducers(),
            middlewares: registry.makeMiddlewares(),
            env: ()
        )
        let states = await store.stateStream()
        store.send(())

        let final = await waitUntil(
            stream: states,
            timeoutMs: 800
        ) { state in
            state.source == 1
        }
        return final?.copy
    }

    #expect(await copied(writerFirst: true) == 1)
    #expect(await copied(writerFirst: false) == 0)
}

@Test
func logger_SeesEveryActionWithPostReducerState() async {
    let (logged, sink) = AsyncStream.makeStream(of: String.self)
    let store = Store<Int, Int, Void>(
        state: 0,
        reducers: [{ state, action, _ in state + action }],
        middlewares: [],
        env: (),
        logger: { action, state in sink.yield("\(action) -> \(state)") }
    )

    store.send(2)
    store.send(0)  // no state change, still logged

    var lines = logged.makeAsyncIterator()
    #expect(await lines.next() == "2 -> 2")
    #expect(await lines.next() == "0 -> 2")
}

@Test
func send_IsSafeFromManyThreadsAtOnce() async {
    let store = Store<Int, Int, Void>(
        state: 0,
        reducers: [{ state, action, _ in state + action }],
        middlewares: [],
        env: ()
    )
    let states = await store.stateStream()

    DispatchQueue.concurrentPerform(iterations: 8) { _ in
        for _ in 0..<1000 {
            store.send(1)
        }
    }

    let final = await waitUntil(
        stream: states,
        timeoutMs: 2000
    ) { state in
        state == 8000
    }

    #expect(final == 8000)
}

@Test
func blockingMiddleware_DoesNotDelayTheNextAction() async {
    let (started, signal) = AsyncStream.makeStream(of: Void.self)
    let store = Store<Int, Int, Void>(
        state: 0,
        reducers: [{ state, action, _ in state + action }],
        middlewares: [
            { _, action, _ in
                if action == 1 {
                    signal.yield()
                    usleep(1_000_000)  // blocks its thread, not just its task
                }
                return .none
            }
        ],
        env: ()
    )
    let states = await store.stateStream()

    store.send(1)
    for await _ in started { break }
    store.send(2)

    // on the store's actor the middleware would hold it for the whole second
    let final = await waitUntil(
        stream: states,
        timeoutMs: 500
    ) { state in
        state == 3
    }

    #expect(final == 3)
}
