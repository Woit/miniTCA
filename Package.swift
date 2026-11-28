// swift-tools-version: 6.0
// The swift-tools-version declares the minimum version of Swift required to build this package.

import PackageDescription

let package = Package(
    name: "miniTCA",
    platforms: [
        .iOS(.v15),
        .macOS(.v12),
        .tvOS(.v15),
        .watchOS(.v8),
    ],
    products: [
        .library(
            name: "miniTCA",
            targets: ["miniTCA"]
        )
    ],
    targets: [
        .target(
            name: "miniTCA"
        ),
        .testTarget(
            name: "miniTCATests",
            dependencies: ["miniTCA"]
        ),
    ]
)
