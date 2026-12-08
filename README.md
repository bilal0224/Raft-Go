# Raft-Go: Raft Consensus and a Replicated Key-Value Store

An implementation of the **Raft consensus algorithm** in Go, with a **fault-tolerant key-value store** built on top of it. A group of servers agrees on one ordered log of operations, so the store stays consistent even when the leader fails or messages are lost.

Built as a Distributed Systems course assignment on the MIT 6.824 (Spring 2017) lab framework. The framework provides the simulated network (`labrpc`), the `Persister` and the test suites; the Raft logic and the key-value service in this repository are my own implementation.

## What Raft does

Raft keeps a cluster of servers in agreement:

1. **Leader election.** Every server starts as a follower. If a follower hears nothing from a leader before its randomized election timeout (250–350 ms) runs out, it becomes a candidate, increases its term and asks the others for votes (`RequestVote`). A candidate that wins a majority becomes the leader.
2. **Log replication.** Clients send commands to the leader. The leader appends each command to its log and sends it to the followers (`AppendEntries`), which also acts as a heartbeat.
3. **Commit and apply.** Once an entry is replicated on a majority, it is committed. Every server then applies committed entries, in order, to its state machine through the `applyCh` channel.

## What is implemented

| Part | File | Details |
| --- | --- | --- |
| Raft peer | `raft/raft.go` | Follower, candidate and leader states; randomized election timeouts; `RequestVote` and `AppendEntries` RPC handlers; heartbeats; tracking of the commit index; delivering committed entries on `applyCh`; the `Make`, `Start` and `GetState` API |
| Key-value server | `kvraft/server.go` | `Get`, `Put` and `Append`, each submitted to Raft as a log entry and executed only after it commits; requests to a non-leader are rejected so the client retries elsewhere; duplicate detection by client ID and request ID, so a retried request is not applied twice |
| Client (Clerk) | `kvraft/client.go` | Finds the current leader by trying servers in turn and retries until a request succeeds |
| Shared types | `kvraft/common.go` | RPC argument and reply types and error codes |

**Not implemented:** persistence and crash recovery (`persist` and `readPersist` are stubs), and log compaction or snapshots. This is a simplified Raft: for example, the leader sends its log to followers instead of tracking each follower's `nextIndex`.

## How it fits together

```
 Client (Clerk)
      │  Get / Put / Append
      ▼
 KV server on the leader ──Start(op)──▶ Raft leader
                                          │ AppendEntries (log entries + heartbeats)
                                          ▼
                                    Raft followers
                                          │ entry committed on a majority
                                          ▼
 KV server on every peer ◀──applyCh── committed entries, applied in order
```

## Running it

The code runs inside the MIT 6.824 Spring 2017 lab framework, which supplies the network simulator and the tests. It uses Go's older GOPATH layout, so Go modules must be turned off.

1. Download the 6.824 Spring 2017 lab skeleton from the course website ([pdos.csail.mit.edu/6.824](https://pdos.csail.mit.edu/6.824/)) and put it at `~/6.824`.
2. Copy this repository's files over the skeleton's:
   ```bash
   cp raft/raft.go   ~/6.824/src/raft/
   cp kvraft/*.go    ~/6.824/src/kvraft/
   ```
3. Set up Go:
   ```bash
   export GOPATH=~/6.824
   export GO111MODULE=off
   ```
4. Run the test suites:
   ```bash
   cd ~/6.824/src/raft   && go test -run 2A    # leader election
   cd ~/6.824/src/raft   && go test -run 2B    # log replication
   cd ~/6.824/src/kvraft && go test -run 3A    # key-value service
   ```

The tests start several Raft peers on a simulated network, then disconnect leaders, drop messages and send concurrent client requests, checking that every server ends up with the same results.

## Tech

Go, goroutines and channels, mutex-based concurrency, RPC over a simulated unreliable network.
