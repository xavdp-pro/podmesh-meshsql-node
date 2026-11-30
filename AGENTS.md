# Agents Guide — `podmesh-meshsql-node`

- **Language Policy**: All source code, types, tests, commits, and documentation in this repository MUST be written in English (`en-US`).
- **Zero-Dependency Rule**: Never add runtime dependencies to `package.json`. Keep `src/index.js` pure ESM on built-in Node.js primitives.
- **Verification**: Run `MESHSQL_BIN=/path/to/meshsql npm test` (`node --test`) against a live `meshsql` daemon; never mock the database engine.
