import Foundation

func collectNext<T>(_ stream: AsyncStream<T>, count: Int, timeout: Duration = .seconds(1)) async -> [T] {
    var result: [T] = []
    let deadline = ContinuousClock.now.advanced(by: timeout)
    var iterator = stream.makeAsyncIterator()
    while result.count < count, ContinuousClock.now < deadline {
        let value = try? await withTaskCancellationHandler(
            operation: {
                try await Task.sleep(for: .milliseconds(1))
                return await iterator.next()
            },
            onCancel: {}
        )
        if let value { result.append(value)
        }
    }
    return result
}

enum WaitResult<S: Sendable> {
    case matched(S)
    case timedOut
}

@discardableResult
func waitUntil<State: Sendable>(
    stream: AsyncStream<State>,
    timeoutMs: UInt64,
    predicate: @Sendable @escaping (State) -> Bool
) async -> State? {
    await withTaskGroup(of: WaitResult<State>.self) { group in
        // Listener task: yields when predicate matches
        group.addTask {
            for await value in stream where predicate(value) {
                return .matched(value)
            }
            // Stream finished unexpectedly: treat as timeout
            return .timedOut
        }

        // Timeout task: sleeps and then signals timedOut
        group.addTask {
            try? await Task.sleep(nanoseconds: timeoutMs * 1_000_000)
            return .timedOut
        }

        for await result in group {
            switch result {
            case let .matched(value):
                group.cancelAll()
                return value

            case .timedOut:
                group.cancelAll()
                return nil
            }
        }

        return nil
    }
}
