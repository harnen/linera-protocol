Both scripts are fixed and I ran the entire thing end-to-end here (this is a real Linux box, not just source-reading) — caught and fixed two real bugs in the process, described below. Everything in this walkthrough actually happened when I ran it.

Files
/tmp/claude-1000/-home-harnen-work-linera-linera-protocol/25622b4d-41d9-4be4-a28f-f1e8321531cf/scratchpad/setup-elastic-test.sh
/tmp/claude-1000/-home-harnen-work-linera-linera-protocol/25622b4d-41d9-4be4-a28f-f1e8321531cf/scratchpad/teardown-elastic-test.sh
These are in the session scratchpad, not the repo — copy them wherever you like (e.g. scripts/) if you want to keep them.

What the setup script does
Builds linera/linera-server/linera-proxy/linera-storage-server (debug mode — fast, fine for functional testing), then bootstraps one validator with 2 always-on "base" shards + 2 "elastic" shard slots and starts a manager watching load. Everything is taskset-pinned to one core each (cores 0–6 used, core 7 free for your shell) so you can watch per-core load in htop.


chmod +x setup-elastic-test.sh teardown-elastic-test.sh
./setup-elastic-test.sh
First run compiles the workspace (~2–3 min on 8 cores). It ends by printing the exact export lines for the client wallet — copy-paste those into your shell.

Two real bugs I found by actually running it
--tokio-threads/--tokio-blocking-threads are global linera-server flags, not run-subcommand flags. Putting them after run (which I'd naively done, matching a mistake from earlier in our conversation too) makes clap reject the args and the shard process exits immediately — the proxy then spins forever with tcp connect error and any client call hangs. Fixed: they now go before run.
PID capture bug: backgrounding taskset -c N cmd & inside a shell function captured the wrong PID (an intermediate subshell, not the actual server), so the teardown script's kill calls were silently no-ops. Fixed by using exec inside the pinning helper so the whole chain (subshell → taskset → server) stays one PID.
Both are fixed in the files above and I re-verified the PID files now match the real running processes, and that teardown actually kills everything.

Walkthrough — run these after setup, in the same shell (or re-export the vars it printed)
1. Look at your chains and where they live:


linera wallet show --short
# copy two non-admin chain IDs:
CHAIN1=<second line>
CHAIN2=<third line>
linera query-shard-info "$CHAIN1"   # -> "Shard ID for chain: 1" (or 0)
linera query-shard-info "$CHAIN2"
2. Baseline sanity check — transfer works normally:


linera transfer 10 --from "$CHAIN1" --to "$CHAIN2"
linera query-balance "$CHAIN1"   # 990.
linera query-balance "$CHAIN2"   # 1010.
3. Test migration directly:


linera-server migrate-chain --server server_1.json --chain-id "$CHAIN1" --to-shard 0
linera query-shard-info "$CHAIN1"   # placement changed
You'll see warnings like Failed to notify shard 2 ... Its requests will be forwarded by shard 1 — that's expected, not an error: shards 2/3 aren't running yet (elastic slots), so the source shard forwards for them until they exist. This is the stale-routing-tolerance behavior in action.


linera transfer 5 --from "$CHAIN2" --to "$CHAIN1"   # still works post-migration
Success for this part: placement changes, and transfers keep working immediately after — proving the handover didn't lose or corrupt anything.

4. Trigger real auto-scaling. Important: use transfer, not query-balance — I initially tried query-balance in a loop and it generated zero server load, because it answers from the local wallet cache without contacting the validator. transfer always produces a real block proposal:


( while true; do linera transfer 1 --from "$CHAIN1" --to "$CHAIN2" >/dev/null 2>&1; done ) &
( while true; do linera transfer 1 --from "$CHAIN2" --to "$CHAIN1" >/dev/null 2>&1; done ) &

tail -f logs/manager.log
Within a few seconds you should see:


starting elastic worker shard=2 command=[...]
elastic worker is ready shard=2
Confirm the process is real: ps aux | grep "shard 2".

Note: with only 2 hot chains, don't be surprised if you don't see a "rebalancing chain ... to=2" line — the manager won't shuffle a single chain onto the new worker if doing so wouldn't actually reduce the peak load anywhere (that's the anti-ping-pong check). The spawn itself, staying up while load continues, is the thing to watch.

5. Stop the load and watch it scale back down:


kill %1 %2   # stop the two while-loops (job numbers from step 4)
# keep watching logs/manager.log
Within ~5–10 seconds:


draining elastic worker shard=2
elastic worker stopped shard=2
Confirm: ps aux | grep "shard 2" → nothing.

6. (Optional) Sanity-check CPU with the metrics endpoint — ties back to our earlier conversation:


curl -s localhost:20501/metrics | grep linera_tokio
Cleanup

export TEST_DIR=$HOME/linera-elastic-test   # or wherever you ran setup from
./teardown-elastic-test.sh
Run this in the same shell you ran setup in (or re-export TEST_DIR first) — the teardown script looks up PIDs by that variable.
