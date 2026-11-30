# Lineage — `podmesh-meshsql-node`

- **`v2.5.6`**: Initial release aligned with [`podmesh-meshsql`](https://github.com/xavdp-pro/podmesh-meshsql) `v2.5.6` and [`podmesh-meshfs`](https://github.com/xavdp-pro/podmesh-meshfs) `v2.5.6`.
- **`v2.6.0`**: Native `meshsql/f1` (`MSF1`) multiplexed binary protocol over `0600` UDS and `TCP_NODELAY` sockets (`PersistentF1Channel`), eliminating JSON/HTTP per-query framing overhead while preserving zero external dependencies.
