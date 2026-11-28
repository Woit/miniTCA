// swift-tools-version: 6.0
// The swift-tools-version declares the minimum version of Swift required to build this package.

import PackageDescription

let package = Package(
    name: "miniTCA",
    platforms: [
        .iOS(.v18),
        .macOS(.v14),
        .watchOS(.v9)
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
        )
    ]
)
