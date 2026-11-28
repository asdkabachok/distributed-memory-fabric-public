# Contributing

Open a draft pull request from a topic branch and explain any effects on compatibility, ordering, or recovery. Contributions are licensed under [Apache-2.0](LICENSE).

Run these checks from the workspace root.

```sh
cargo fmt --all -- --check
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
```

For allocator, transport, or NBD changes, also run the Linux [QEMU test](README.md#сборка). It activates swap only inside the disposable guest. Include Windows build and test coverage when modifying shared crates or transport.

Performance changes should include paired measurements for the same binary configuration, CPU, kernel, storage, topology, and access pattern. Include raw measurements and enough information to reproduce the run. Separate errors and timeout counts from successful operation latency. For security reports, follow [SECURITY.md](SECURITY.md).
