# Contributing

Thanks for helping improve RaftKV.

## Before opening a pull request

1. Keep changes focused and explain the Raft or application-level invariant
   being preserved.
2. Add or update tests for every behavior change. Consensus and storage changes
   should include failure/restart coverage where practical.
3. Format Go code with `gofmt`.
4. Run the complete local checks:

   ```sh
   go vet ./...
   go test -count=1 ./...
   go test -race -count=1 ./...
   ```

5. Update the README when commands, API behavior, configuration, or known
   limitations change.

## Consensus and storage changes

Safety is more important than availability. Do not acknowledge a write before
it is committed and applied, do not discard committed log entries, and do not
change persistent-state ordering without crash-recovery tests. Document any
intentional deviation from the Raft paper.
