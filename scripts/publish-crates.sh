#!/bin/sh
set -eu

cargo publish --locked -p limebase-turso-macros
cargo publish --locked -p limebase-turso-ext
cargo publish --locked -p limebase-turso-ast
cargo publish --locked -p limebase-turso-parser
cargo publish --locked -p limebase-turso-sdk-kit-macros
cargo publish --locked -p limebase-turso-core
cargo publish --locked -p limebase-turso-sqlite
cargo publish --locked -p limebase-turso-sdk-kit
cargo publish --locked -p limebase-turso-sync-engine
cargo publish --locked -p limebase-turso-sync-sdk-kit
cargo publish --locked -p limebase-turso
