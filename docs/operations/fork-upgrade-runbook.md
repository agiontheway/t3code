# Fork upgrade runbook: 0.0.45 → 0.1.0

How to move an installed copy of this fork from the 0.0.45 desktop app ("T3 Code (Alpha)") to the
0.1.0 desktop app ("T3 Code (Beta)"), what changes on disk, and how to roll back. Upgrade one Linux
machine first and run the checks below before upgrading the others.

## What changes

|                                  | 0.0.45                 | 0.1.0                 |
| -------------------------------- | ---------------------- | --------------------- |
| App name                         | T3 Code (Alpha)        | T3 Code (Beta)        |
| Linux install directory          | `/opt/T3 Code (Alpha)` | `/opt/T3 Code (Beta)` |
| macOS app                        | `T3 Code (Alpha).app`  | `T3 Code (Beta).app`  |
| Electron profile                 | `T3 Code (Alpha)`      | `t3code-v2`           |
| Database in `<T3 home>/userdata` | `state.sqlite`         | `statev2.sqlite`      |

The Electron profile lives in the platform's app-data directory (`~/.config` on Linux,
`~/Library/Application Support` on macOS). The T3 home (`~/.t3` by default), settings, secrets,
attachments and Signal connection state stay where they are and are shared by both versions.

On first start, 0.1.0 takes a read-only snapshot of `state.sqlite` and saves it as
`statev2.sqlite`, then migrates only the copy. `state.sqlite` is never modified. Threads, scheduled
wake-ups and cross-provider children from 0.0.45 are carried into the copy; children keep their
place under their parent's **Lineage** instead of appearing in the sidebar.

## Before you start

1. Let running agents finish, or interrupt them.
2. Quit T3 Code, including any background server it started.
3. Optional: back up `<T3 home>/userdata`. The upgrade does not write to `state.sqlite`, but a
   backup makes rollback independent of that guarantee.

## Linux (`.deb`)

1. Install the 0.1.0 package over the old one, for example `sudo apt install ./T3-Code-*.deb`.
   dpkg replaces the package, so `/opt/T3 Code (Alpha)` is removed and the app is now in
   `/opt/T3 Code (Beta)`.
2. Update anything that points at the old path: custom launchers, autostart entries, shell aliases,
   scripts or service units.
3. If you used the AppImage instead, replace the old AppImage file with the new one and update
   launchers the same way.

## macOS

1. Install `T3 Code (Beta).app` from the 0.1.0 dmg into Applications.
2. Quit `T3 Code (Alpha)` if it is still running, then delete `T3 Code (Alpha).app`, so only one
   version starts against the shared T3 home.

## First start checks

1. Start T3 Code (Beta). The first start is slower while `statev2.sqlite` is created and migrated.
2. **Connect sign-in.** The new `t3code-v2` Electron profile starts empty apart from drafts, layout
   and theme, which are copied from the old profile. Open **Settings → Connections** and sign in to
   T3 Connect again if it shows you signed out.
3. **Threads.** Your projects and threads are listed as before. Cross-provider children do not
   appear in the sidebar; they are under **Thread details → Lineage** on their parent.
4. **Scheduled wake-ups.** Existing schedules stay dormant until you send a message in their
   thread, as after any restart. Minute wake-ups that were pending at upgrade time are gone.
5. **Cross-provider agents.** Settings under **Settings → Integrations → Agents** are kept. The
   agent tools are now named `mcp__t3-code__agent_*` for both Claude and Codex. Update any prompt,
   skill or permission rule that used the old `mcp__t3__agent_*` names.
6. **Signal.** The connector worker needs no changes. Send `/help` in the linked group and confirm a
   command reaches its thread.

## Rollback

1. Quit T3 Code (Beta).
2. Reinstall the 0.0.45 package (Linux: install the 0.0.45 `.deb`, which moves the app back to
   `/opt/T3 Code (Alpha)`; macOS: reinstall `T3 Code (Alpha).app` and delete the Beta app).
3. 0.0.45 reads the untouched `state.sqlite` and its own Electron profile. You get your data as it
   was at the moment of the upgrade; anything done in 0.1.0 stays only in `statev2.sqlite`.

## Re-upgrading after a rollback

0.1.0 creates `statev2.sqlite` only when it does not exist. If you upgrade again, it reopens the
existing copy and does not pick up work done in 0.0.45 since the first upgrade.

To import again from `state.sqlite`, quit T3 Code and delete `statev2.sqlite` together with its
`statev2.sqlite-wal` and `statev2.sqlite-shm` files, then start 0.1.0. This discards everything
that was done in 0.1.0.

## 0.1.6

Merge upstream with its linked-environment delegation, completion acknowledgements, secret requests,
and settings layout intact. Remote `delegate_task` deliberately bypasses the fork's local admission
policy; `agent_*` stays local. Native waits also stop on approvals, while `agent_wait` retains its
question-or-terminal predicate and timeout clamps.

The sidebar row now lives in `sidebar/SidebarThreadRow.tsx`; its usage line moves with it. Keep
Agents and Signal under Integrations alongside the new Browser, Devices, Labs and Connections pages.
Projection usage stays on the SQL store after upstream removed the memory layer. Credential reuse
must compare both upstream's subagent bit and all fork capability bits. Upstream now inlines task
results; alias-owned wakes must include output only through the fork's capped payload.

Use upstream's patched-dependency pins and regenerate the lockfile. Resolve catalog-backed patched
packages to exact override versions for lockfile-free installer staging. The fork installer workflow
and Connect-required build gate remain in place.

## 0.1.8

Keep upstream's late-result idle-parent wakes and sibling wakeups after an interrupted completion
delivery. Completion delivery still uses upstream's mailbox path; heartbeat and Signal
`start_if_idle` admission remains under the same thread dispatch lock. A queued or active completion
wake makes those deliveries retry as busy, without recording a rejection. A heartbeat admitted
first leaves the completion result to upstream's queue and acknowledgement rules. Stop and
interrupt fences remain in force for fork wakeups. Alias-owned completion text and output caps
continue to wrap upstream's delivery inputs.

Preserve both upstream and fork credential capability checks, including the subagent bit. Codex's
direct-only wait registration coexists with the fork's disabled-tool list. Use Effect's split
SecureRandom service, the in-process MCP middleware and the projection replay test helper. Keep
Agents, Signal and usage displays on upstream's layouts; keep sidebar usage aggregates out of
agent-awareness queries. Pin every patched dependency exactly
before regenerating the lockfile. Stamp the four release manifests as 0.1.8 separately from the
merge: the upstream tag still carries 0.1.7.

## 0.1.11

Use Node 26.13.1, matching upstream's engines. Keep upstream's background delegation,
self-settlement and completion acknowledgement flow, including child-thread names in native wakes.
Reapply fork admission under the same dispatch lock: queued or active completion deliveries keep
heartbeat and Signal `start_if_idle` retryable as busy. Alias wakes retain their capped payload.
Relative heartbeat wakeups remain independent of the cron reactor's active-thread set.

Keep both credential capability sets and the upstream subagent bit when reusing credentials.
Codex's direct delegation registration must honor the fork's delegation gate too. Register
caller-bound fork tools with upstream's outside-client visibility annotation. Upstream migrations
now reach 102 and run individually; fork migrations remain 1–5 in their separate ledger. A current
fork ledger and migration-50 validation must allow upstream's read-only startup recheck.

Adapt Agents, Signal and usage displays to upstream's translated settings layout. Add only English
catalog entries for fork copy. Preserve exact patched-dependency override pins and regenerate the
lockfile. Stamp the four release manifests as 0.1.11 separately: the upstream tag carries 0.1.10.

## 0.1.13

Keep upstream's independent child settlement (#43558): a finished child may settle once its
parent holds its results, even while that parent stays active. Settlement does not cancel relative
heartbeat wakeups; they remain independent of the cron active-thread set. Heartbeat and Signal
`start_if_idle` still share dispatch admission with queued and active completion deliveries.

Preserve upstream's background-wait capability alongside the fork capability set when issuing or
reusing credentials. Keep linked-environment `delegate_task` upstream and `agent_*` local. The scanner
now supplies the fork's symlink exclusion behavior upstream. Keep the Connect build note in the
renamed `02_connect-setup.md`. Upstream migrations reach 119; fork migrations remain 1–5 separately.

Use Node 26.13.1 and exact override pins for every patched dependency. Preserve the 62 fork English
keys; upstream's i18n check also requires them in other locales, which this parity merge leaves
untouched. Stamp the four release manifests as 0.1.13 separately: the tag carries 0.1.12.

## 0.1.16

Keep upstream's MCP gateway, skills settings, worktree preparation and typed steer declines.
External Claude sends queue behind live questions, including a question opened after preflight;
completion wakes promoted to steering follow the same guard. Keep question registration and prompt
enqueue serialized, with the effect worker providing the single durable decline fallback. The CLI's
explicit question-answering behavior remains upstream's. Heartbeat and Signal retain idle admission
and stop/interrupt fences; linked-environment delegation stays upstream and agent aliases stay local.

Carry usage through shell patches and compact transport, and route defaults through provider deltas
and capability compaction. Use Node 26.14.0, remove retired translation pins and pin every current
patched dependency exactly. Upstream migrations reach 135; fork migrations remain 1–5 separately.
Keep the 62 fork English keys; the ten other locale catalogs remain upstream's. Keep macos-15 and
macos-15-intel with Xcode 26 selection. Stamp the four release manifests as 0.1.16 separately: the tag
carries 0.1.15.

## 0.1.17

Keep the Claude question lock through prompt offers and external interrupts. Check pending requests
on the narrowed send read and after wake promotion or a change to restart. Scheduled retries, linked
questions and delegated completions must wait for the run to finish. Heartbeats retry the same idle
admission. Codex references native task results and keeps the capped alias payload inline.

Check the separate fork ledger (1–5) even when upstream has reached 164. Repair legacy migration 50
before running upstream migrations. Keep Node 26.14.0, the Alchemy beta.88 catalog and exact patched
dependency pins including Nitro UI 0.6.1. Stamp the four 0.1.16 release manifests separately.

## 0.1.18

Use Node 26.15.1 and pnpm 12.26.0. Pin all 54 patched dependencies exactly before regenerating
the lockfile. Upstream reaches migration 185. Both server and CLI check the separate fork ledger
(1–5), and the CLI must hold ownership even when only that ledger needs work.

Keep the Claude question lock through the final check and the entire send, including on provider
wake turns. Defer both auto and explicit steer intents and check again after launch notices can
become steers. Preserve the original mixed alias wake prefix for queued messages without an offset.
Use direct contracts exports. Stamp the four 0.1.17 release manifests separately.
