#!/bin/sh
set -eu

cargo publish --locked -p limebase-turso-core
cargo publish --locked -p limebase-turso-sdk-kit
cargo publish --locked -p limebase-turso-sync-engine
cargo publish --locked -p limebase-turso-sync-sdk-kit
cargo publish --locked -p limebase-turso
