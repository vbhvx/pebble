<!-- senior-loop -->
# Pebble
A distributed key-value store written from scratch in TypeScript: an LSM storage engine on every node (write-ahead log, SSTables, compaction), consistent-hash partitioning with virtual nodes, N=3 leaderless quorum replication with read repair and hinted handoff, add-node rebalancing, a client library and CLI, and a linearizability checker that tests the consistency it claims.

## Stack
TypeScript on Node 23.6+ (no database, runs `.ts` directly), Node test runner

## Run locally
```bash
npm install
```

## Check your work
```bash
npm test
npm run typecheck
```

## Layout
- `bench/`
- `bin/`
- `scripts/`
- `src/`: bench, check, client, net, node, ring, storage, testkit
- `test/`
- `web/`

## Rules
- Before writing code, explain your plan in plain English and wait for my OK.
- Make small changes: one slice a user can do end to end, readable in about two minutes.
- Never delete or rewrite files I did not mention.
- No new libraries, and no changes to stored data shapes, without asking.
- If the same bug survives two fixes, stop and tell me what you learned so I can restart clean.
- In your summary, point me to every changed line that touches money, deletes or reshapes data, controls access, or sends data outside the app.

## Done means
Tests pass, and I have run it and seen the output myself.
