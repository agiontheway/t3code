import type { SDKMessage, SDKUserMessage } from "@anthropic-ai/claude-agent-sdk";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  NodeId,
  ProjectId,
  type RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { type OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ClaudeSettings } from "@t3tools/contracts/settings";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Fiber from "effect/Fiber";
import { dual } from "effect/Function";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Scheduler from "effect/Scheduler";
import * as Schema from "effect/Schema";
import { vi } from "vite-plus/test";
import * as Stream from "effect/Stream";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as ClaudeAdapter from "./Adapters/ClaudeAdapter.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as Option from "effect/Option";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";

// fork: Observe guard reads without changing the adapter's checks or the live SDK boundary.
vi.mock("effect/Ref", async (importOriginal) => ({
  ...(await importOriginal<typeof Ref>()),
}));

const sessionId = "automatic-delivery-session";
const settings = Schema.decodeSync(ClaudeSettings)({});
const refusal =
  "The user doesn't want to take this action right now. STOP what you are doing and wait for the user to tell you how to proceed.";
const statusIds = ["status-1", "status-2", "status-3", "status-4"];
const modelSelection = {
  instanceId: ProviderInstanceId.make("claudeAgent"),
  model: "claude-sonnet-4-6",
};

function frame(value: unknown): SDKMessage {
  return value as SDKMessage;
}

const batch = frame({
  type: "assistant",
  uuid: "batch",
  session_id: sessionId,
  parent_tool_use_id: null,
  message: {
    id: "tool-batch",
    role: "assistant",
    type: "message",
    model: modelSelection.model,
    content: [
      { type: "tool_use", id: "build", name: "Bash", input: { command: "make" } },
      ...statusIds.map((id) => ({
        type: "tool_use",
        id,
        name: "mcp__t3-code__task_status",
        input: { taskId: id },
      })),
    ],
    stop_reason: "tool_use",
    stop_sequence: null,
    usage: { input_tokens: 1, output_tokens: 1 },
  },
});

const toolResult = (id: string, cancelled: boolean) =>
  frame({
    type: "user",
    uuid: `result-${id}`,
    session_id: sessionId,
    parent_tool_use_id: null,
    message: {
      role: "user",
      content: [
        {
          type: "tool_result",
          tool_use_id: id,
          is_error: cancelled,
          content: cancelled ? refusal : id === "build" ? "build OK" : "Task completed normally",
        },
      ],
    },
    ...(cancelled ? { tool_result_meta: [{ id, non_execution_kind: "cancelled" }] } : {}),
  });

const result = (uuid: string, aborted: boolean) =>
  frame({
    type: "result",
    subtype: "success",
    uuid,
    session_id: sessionId,
    is_error: false,
    num_turns: 1,
    result: "",
    stop_reason: "end_turn",
    terminal_reason: aborted ? "aborted_tools" : "completed",
    permission_denials: [],
    duration_ms: 1,
    duration_api_ms: 1,
    total_cost_usd: 0,
    usage: { input_tokens: 1, output_tokens: 1 },
    modelUsage: {},
  });

// fork: Reproduce SDK question withdrawal on an offered steer through the durable worker.
const deliveries = [
  "steer",
  "auto send",
  "explicit steer send",
  "late launch notice",
  "restart",
  "restart after preflight",
  "restart after commit",
  "restart registration behind dispatch",
  "goal auto after preflight",
  "goal steer after preflight",
  "goal resume after preflight",
  "post-check steer",
  "locked-check steer",
  "queue",
  "delegated completion wake",
  "linked child question",
  "heartbeat",
  "tool result",
  "native background completion",
] as const;

it.effect.each(deliveries)("preserves an open question for other-session %s", (delivery) =>
  Effect.gen(function* () {
    const lateRestart =
      delivery === "restart after commit" || delivery === "restart registration behind dispatch";
    const goalText =
      delivery === "goal resume after preflight"
        ? "/goal resume"
        : delivery.startsWith("goal ")
          ? "/goal ship it"
          : undefined;
    const preflightRace = delivery === "restart after preflight" || goalText !== undefined;
    const messageText = goalText ?? "Progress from another session";
    const cwd = yield* checkpointWorkspace("claude-automatic-delivery");
    const sdkMessages = yield* Queue.unbounded<SDKMessage>();
    const offers: SDKUserMessage[] = [];
    let interrupts = 0;
    let closes = 0;
    let canUseTool: ClaudeAdapter.ClaudeAgentSdkQueryOptions["canUseTool"];
    // @effect-diagnostics-next-line abortControllerInEffect:off - The fake SDK interrupts its batch independently of the test fiber.
    const batchAbort = new AbortController();
    const adapter = yield* ClaudeAdapter.makeClaudeAdapter({
      instanceId: modelSelection.instanceId,
      settings,
      environment: {},
      attachmentsDir: cwd,
      fileSystem: yield* FileSystem.FileSystem,
      path: yield* Path.Path,
      random: yield* SecureRandom.SecureRandom,
      idAllocator: yield* IdAllocator.IdAllocatorV2,
      queryRunner: {
        allocateSessionId: Effect.succeed(sessionId),
        open: (input) => {
          canUseTool = input.options.canUseTool;
          return Effect.succeed({
            messages: Stream.fromQueue(sdkMessages),
            hasListeningServer: Effect.succeed(false),
            offer: (message) =>
              Effect.sync(() => {
                offers.push(message);
                // Model the supplied AskUserQuestion withdrawal trace, including next-priority input; this fake does not prove CLI behavior.
                if (offers.length > 1 && delivery !== "locked-check steer") {
                  batchAbort.abort({ kind: "interrupt" });
                }
              }),
            setModel: () => Effect.void,
            applyFlagSettings: () => Effect.void,
            setPermissionMode: () => Effect.void,
            renameSession: () => Effect.void,
            backgroundTasks: () => Effect.succeed(false),
            mcpServerStatus: Effect.succeed([]),
            readMcpResource: () => Effect.die("unexpected MCP resource read"),
            callMcpTool: () => Effect.die("unexpected MCP tool call"),
            mcpAuthenticate: () => Effect.die("unexpected MCP sign-in"),
            mcpSubmitOAuthCallbackUrl: () => Effect.die("unexpected MCP sign-in"),
            reconnectMcpServer: () => Effect.die("unexpected MCP reconnect"),
            listPermissionRules: Effect.die("unexpected permission rules read"),
            stopTask: () => Effect.void,
            interrupt: Effect.sync(() => {
              interrupts++;
            }).pipe(Effect.andThen(Effect.die("automatic delivery must never interrupt"))),
            close: Effect.sync(() => {
              closes++;
            }),
          });
        },
        forkSession: () => Effect.die("unused"),
        subagentLaunchToolUseId: () => Effect.succeed(null),
        subagentModel: () => Effect.succeed(null),
        assertComplete: Effect.void,
      },
    });
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = ThreadId.make("thread:automatic-delivery");
      const projectId = ProjectId.make("project:automatic-delivery");
      const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
        orchestrator.streamDomainEvents.pipe(
          Stream.filter(predicate),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create"),
        threadId,
        projectId,
        title: "Automatic delivery",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: cwd,
        createdBy: "user",
        creationSource: "web",
      });
      const running = yield* watch(
        (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
      );
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("first"),
        threadId,
        messageId: MessageId.make("first"),
        text: "Build and check all four tasks.",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      yield* worker.drain();
      yield* Fiber.join(running);
      const toolReady = yield* watch(
        (event) =>
          event.type === "turn-item.updated" &&
          event.payload.nativeItemRef?.nativeId === "status-4",
      );
      yield* Queue.offer(sdkMessages, batch);
      yield* Fiber.join(toolReady);
      if (delivery === "native background completion") {
        const started = yield* watch(
          (event) =>
            event.type === "provider-thread.updated" &&
            event.payload.pendingBackgroundTasks?.some(
              (task) => task.taskId === "task-question-steer",
            ) === true,
        );
        yield* Queue.offer(
          sdkMessages,
          frame({
            type: "system",
            subtype: "task_started",
            task_id: "task-question-steer",
            tool_use_id: "build",
            description: "Background build",
            is_backgrounded: true,
            task_type: "local_bash",
            uuid: "task-question-steer-start",
            session_id: sessionId,
          }),
        );
        yield* Fiber.join(started);
      }
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const restartSend = threads
        .sendToThread({
          projectId,
          threadId,
          commandId: CommandId.make("other-session-message"),
          messageId: MessageId.make("other-session-message"),
          text: messageText,
          attachments: [],
          mode:
            delivery === "auto send"
              ? "auto"
              : delivery === "explicit steer send"
                ? "steer"
                : goalText === undefined
                  ? "restart"
                  : delivery === "goal steer after preflight"
                    ? "steer"
                    : "auto",
          createdBy: "agent",
          creationSource: "mcp",
          senderThreadId: ThreadId.make("thread:sender"),
        })
        .pipe(
          Effect.tap((sent) =>
            Effect.sync(() => assert.equal(sent.delivery, lateRestart ? "restarted" : "queued")),
          ),
          // fork: Upstream Claude rejects resume/pause; rejection must preserve the live question too.
          Effect.catchIf(
            (cause) =>
              delivery === "goal resume after preflight" &&
              cause._tag === "OrchestratorDispatchError",
            (cause) =>
              Effect.sync(() => {
                assert.include(String(cause.cause), "Claude goals cannot be paused or resumed");
              }),
          ),
        );
      // fork: Pause a real send after preflight, then let question ingestion win the dispatch lock.
      const restartReachedDispatch = yield* Deferred.make<void>();
      const allowRestartDispatch = yield* Deferred.make<void>();
      const dispatch = orchestrator.dispatch;
      using _restartGate = vi.spyOn(orchestrator, "dispatch").mockImplementation((command) => {
        const dispatched = dispatch(command);
        return preflightRace &&
          command.type === "message.dispatch" &&
          command.commandId === "other-session-message"
          ? Effect.gen(function* () {
              assert.equal(
                command.dispatchMode.type,
                goalText === undefined ? "restart_active" : "steer_active",
              );
              yield* Deferred.succeed(restartReachedDispatch, undefined);
              yield* Deferred.await(allowRestartDispatch);
              return yield* dispatched;
            })
          : dispatched;
      });
      const pendingRestart = preflightRace ? yield* restartSend.pipe(Effect.forkScoped) : undefined;
      if (pendingRestart !== undefined) yield* Deferred.await(restartReachedDispatch);
      // fork: Hold the durable interrupt after dispatch; question ingestion is free to run.
      const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const providerSessionId = (yield* orchestrator.getThreadProjection(threadId))
        .providerThreads[0]!.providerSessionId!;
      const control = Option.getOrThrow(yield* sessions.get(providerSessionId));
      const interruptReached = yield* Deferred.make<void>();
      const allowInterrupt = yield* Deferred.make<void>();
      const interrupt = control.interruptTurn;
      using _interruptGate = vi
        .spyOn(control, "interruptTurn")
        .mockImplementation((input) =>
          lateRestart
            ? Deferred.succeed(interruptReached, undefined).pipe(
                Effect.andThen(Deferred.await(allowInterrupt)),
                Effect.andThen(interrupt(input)),
              )
            : interrupt(input),
        );
      // fork: Also reproduce adapter registration while projection waits behind dispatch.
      const sink = yield* EventSink.EventSinkV2;
      const committing = yield* Deferred.make<void>();
      const allowCommit = yield* Deferred.make<void>();
      const registered = yield* Deferred.make<void>();
      const commit = sink.commitCommand;
      using _commitGate = vi
        .spyOn(sink, "commitCommand")
        .mockImplementation((input) =>
          delivery === "restart registration behind dispatch" &&
          input.commandId === "other-session-message"
            ? Deferred.succeed(committing, undefined).pipe(
                Effect.andThen(Deferred.await(allowCommit)),
                Effect.andThen(commit(input)),
              )
            : commit(input),
        );
      const update = Ref.update;
      using _registrationGate = vi.spyOn(Ref, "update").mockImplementation(
        dual(2, <A>(ref: Ref.Ref<A>, f: (value: A) => A) =>
          update(ref, (value) => {
            const next = f(value);
            if (
              next instanceof Map &&
              [...next.values()].some((entry) => entry?.type === "user_input")
            ) {
              Deferred.doneUnsafe(registered, Effect.void);
            }
            return next;
          }),
        ),
      );
      const committedRestart = lateRestart ? yield* restartSend.pipe(Effect.forkScoped) : undefined;
      if (delivery === "restart registration behind dispatch") yield* Deferred.await(committing);
      if (delivery === "restart after commit") yield* Fiber.join(committedRestart!);
      const interruptedDrain =
        delivery === "restart after commit"
          ? yield* worker.drain().pipe(Effect.forkScoped)
          : undefined;
      if (interruptedDrain !== undefined) yield* Deferred.await(interruptReached);
      const draftAnswers = { "Choose a target": "Staging" };
      const pending = yield* watch(
        (event) => event.type === "runtime-request.updated" && event.payload.status === "pending",
      );
      const ask = Effect.promise(() =>
        canUseTool!(
          "AskUserQuestion",
          {
            questions: [
              {
                header: "Target",
                question: "Choose a target",
                options: [
                  { label: "Staging", description: "Test target" },
                  { label: "Production", description: "Live target" },
                ],
                multiSelect: false,
              },
            ],
          },
          {
            signal: batchAbort.signal,
            toolUseID: "question-question-steer",
            requestId: "permission-question-steer",
          },
        ),
      ).pipe(Effect.forkScoped);
      const launch = delivery === "late launch notice";
      if (launch) {
        // fork: The launch notice has passed unattended admission before Claude asks.
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("other-session-message"),
          threadId,
          messageId: MessageId.make("other-session-message"),
          text: messageText,
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
          notification: {
            source: { kind: "system", launchedThreadId: ThreadId.make("thread:launched") },
            outcome: "completed",
            summary: "Launched thread completed",
          },
        });
      }
      const lateQuestion = delivery === "post-check steer" || delivery === "locked-check steer";
      let permission = lateQuestion ? undefined : yield* ask;
      if (delivery === "restart registration behind dispatch") {
        yield* Deferred.await(registered);
        assert.lengthOf((yield* orchestrator.getThreadProjection(threadId)).runtimeRequests, 0);
        yield* Deferred.succeed(allowCommit, undefined);
        yield* Fiber.join(committedRestart!);
      }
      if (permission !== undefined) yield* Fiber.join(pending);
      _registrationGate.mockRestore();
      const before = yield* orchestrator.getThreadProjection(threadId);
      let request = before.runtimeRequests[0]!;
      const parent = before.runs[0]!;
      // fork: the admission reactor retries the same occurrence after the active run.
      const heartbeat = () =>
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("server:heartbeat:question"),
          threadId,
          messageId: MessageId.make("heartbeat:question"),
          text: messageText,
          attachments: [],
          dispatchMode: { type: "start_if_idle" },
          createdBy: "user",
          creationSource: "server",
        });
      if (delivery === "heartbeat") {
        assert.equal((yield* Effect.flip(heartbeat()))._tag, "OrchestratorThreadBusyError");
      } else if (delivery === "linked child question") {
        // fork: same notification and provenance as RemoteDelegation.syncQuestions.
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("server:remote-question:child:question"),
          threadId,
          messageId: MessageId.make("message:remote-question:child:question"),
          text: messageText,
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
          notification: {
            source: { kind: "delegated_task", taskIds: [NodeId.make("child")] },
            sourceRunId: parent.id,
            outcome: "updated",
            summary: "Delegated task has a question",
          },
        });
      } else if (lateRestart) {
        const draining = interruptedDrain ?? (yield* worker.drain().pipe(Effect.forkScoped));
        yield* Deferred.await(interruptReached);
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        assert.isTrue(
          (yield* outbox.listByCommandId(CommandId.make("other-session-message"))).some(
            (effect) =>
              effect.request.type === "provider-turn.interrupt" &&
              effect.request.keepDelegatedTasks === true &&
              effect.request.externalSendStop?.stoppedBy?.threadId === "thread:sender",
          ),
        );
        yield* Deferred.succeed(allowInterrupt, undefined);
        yield* Fiber.join(draining);
        const settledEffects = yield* outbox.listByCommandId(
          CommandId.make("other-session-message"),
        );
        assert.isTrue(
          settledEffects.some(
            (effect) =>
              effect.request.type === "provider-turn.interrupt" && effect.status === "succeeded",
          ),
        );
        // fork: Replaying the send receipt must not create a second queued replacement.
        yield* restartSend;
      } else if (delivery === "native background completion") {
        const completed = yield* watch(
          (event) =>
            event.type === "provider-thread.updated" &&
            !event.payload.pendingBackgroundTasks?.some(
              (task) => task.taskId === "task-question-steer",
            ),
        );
        yield* Queue.offer(
          sdkMessages,
          frame({
            type: "system",
            subtype: "task_notification",
            task_id: "task-question-steer",
            tool_use_id: "build",
            status: "completed",
            output_file: "/workspace/missing-output.txt",
            summary: "Build completed",
            uuid: "task-question-steer-end",
            session_id: sessionId,
          }),
        );
        yield* Fiber.join(completed);
      } else if (delivery === "tool result") {
        const completed = yield* watch(
          (event) =>
            event.type === "turn-item.updated" &&
            event.payload.nativeItemRef?.nativeId === "build" &&
            event.payload.status === "completed",
        );
        yield* Queue.offer(sdkMessages, toolResult("build", false));
        yield* Fiber.join(completed);
      } else if (lateQuestion) {
        // fork: Yield after preflight or inside the lock immediately before the atomic send.
        const paused = yield* Deferred.make<void>();
        const scheduler = yield* Scheduler.Scheduler;
        const dispatcher = scheduler.makeDispatcher();
        const lockWins = delivery === "locked-check steer";
        const pauseAfter = lockWins ? 2 : 1;
        let pendingRef: unknown;
        let questionCount = () => -1;
        let checks = 0;
        let hold = false;
        let resume: (() => void) | undefined;
        const getUnsafe = Ref.getUnsafe;
        using reads = vi.spyOn(Ref, "getUnsafe").mockImplementation(<A>(ref: Ref.Ref<A>): A => {
          const value = getUnsafe(ref);
          if (value instanceof Map && ++checks === pauseAfter) {
            pendingRef = ref;
            questionCount = () => {
              const requests = getUnsafe(ref);
              return requests instanceof Map ? requests.size : -1;
            };
            hold = true;
          }
          return value;
        });
        const probe: Scheduler.Scheduler = {
          executionMode: scheduler.executionMode,
          shouldYield: (fiber) => hold || scheduler.shouldYield(fiber),
          makeDispatcher: () => ({
            scheduleTask: (task, priority) => {
              if (hold) {
                hold = false;
                resume = () => dispatcher.scheduleTask(task, priority);
                Deferred.doneUnsafe(paused, Effect.void);
              } else dispatcher.scheduleTask(task, priority);
            },
            flush: () => dispatcher.flush(),
          }),
        };
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("other-session-message"),
          threadId,
          messageId: MessageId.make("other-session-message"),
          text: "Progress from another session",
          attachments: [],
          dispatchMode: { type: "steer_active", targetRunId: parent.id },
          createdBy: "agent",
          creationSource: "mcp",
          senderThreadId: ThreadId.make("thread:sender"),
        });
        const draining = yield* worker
          .drain()
          .pipe(Effect.provideService(Scheduler.Scheduler, probe), Effect.forkScoped);
        yield* Deferred.await(paused);
        reads.mockRestore();
        const registering = yield* Deferred.make<void>();
        const update = Ref.update;
        using _registrations = vi.spyOn(Ref, "update").mockImplementation(
          dual(2, <A>(ref: Ref.Ref<A>, f: (value: A) => A) => {
            if (ref === pendingRef) Deferred.doneUnsafe(registering, Effect.void);
            return update(ref, f);
          }),
        );
        permission = yield* ask;
        if (lockWins) {
          // fork: Even a scheduler yield after the locked final check cannot publish a question before offer.
          yield* Deferred.await(registering);
          assert.equal(questionCount(), 0);
          assert.lengthOf((yield* orchestrator.getThreadProjection(threadId)).runtimeRequests, 0);
          yield* Effect.sync(() => resume!());
          yield* Fiber.join(pending);
        } else {
          yield* Fiber.join(pending);
          yield* Effect.sync(() => resume!());
        }
        request = (yield* orchestrator.getThreadProjection(threadId)).runtimeRequests[0]!;
        assert.equal(checks, pauseAfter);
        yield* Fiber.join(draining);
      } else if (launch) {
        yield* worker.drain();
      } else if (
        delivery === "restart" ||
        delivery === "auto send" ||
        delivery === "explicit steer send" ||
        pendingRestart !== undefined
      ) {
        if (pendingRestart !== undefined) {
          yield* Deferred.succeed(allowRestartDispatch, undefined);
          yield* Fiber.join(pendingRestart);
        } else {
          yield* restartSend;
        }
        yield* worker.drain();
      } else {
        // fork: Two declined steers must keep their receipt identity, attribution and queue order.
        for (const suffix of delivery === "steer" ? ["", "-second"] : [""]) {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`other-session-message${suffix}`),
            threadId,
            messageId: MessageId.make(`other-session-message${suffix}`),
            text: `Progress from another session${suffix}`,
            attachments: [],
            dispatchMode:
              delivery === "steer"
                ? { type: "steer_active", targetRunId: parent.id }
                : { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: delivery === "delegated completion wake" ? "server" : "mcp",
            senderThreadId: ThreadId.make("thread:sender"),
            ...(delivery === "delegated completion wake"
              ? {
                  notification: {
                    source: { kind: "delegated_task" as const, taskIds: [] },
                    outcome: "completed" as const,
                    summary: "Child completed",
                  },
                }
              : {}),
          });
          yield* worker.drain();
        }
      }
      yield* worker.drain();
      const after = yield* orchestrator.getThreadProjection(threadId);
      assert.deepEqual(
        after.runtimeRequests.find((row) => row.id === request.id),
        request,
      );
      // fork: A deferred restart must not create an interrupt intent or alter the live turn.
      if (delivery === "restart" || preflightRace || lateRestart) {
        assert.deepEqual(
          after.runs.find((run) => run.id === parent.id),
          parent,
        );
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        const effects = yield* outbox.listByCommandId(CommandId.make("other-session-message"));
        assert.equal(
          effects.some(
            (effect) =>
              effect.request.type === "provider-turn.interrupt" ||
              effect.request.type === "provider-turn.restart",
          ),
          lateRestart,
        );
        assert.isFalse(
          after.turnItems.some(
            (item) => item.runId === parent.id && item.type === "run_interrupt_request",
          ),
        );
      }
      const offersBeforeQuestion = delivery === "locked-check steer" ? 2 : 1;
      assert.lengthOf(
        offers,
        offersBeforeQuestion,
        "no prompt may be offered while the question is pending",
      );
      assert.isFalse(batchAbort.signal.aborted);
      assert.equal(interrupts, 0, "no SDK interrupt may reach the pending question");
      assert.equal(closes, 0, "no query close may withdraw the pending question");
      const queued = after.runs.filter((run) => run.status === "queued");
      assert.lengthOf(
        queued,
        delivery === "goal resume after preflight"
          ? 0
          : delivery === "steer"
            ? 2
            : delivery === "queue" ||
                delivery === "restart" ||
                preflightRace ||
                lateRestart ||
                delivery === "linked child question" ||
                launch ||
                delivery === "auto send" ||
                delivery === "explicit steer send" ||
                delivery === "post-check steer" ||
                delivery === "delegated completion wake"
              ? 1
              : 0,
      );
      if (delivery === "post-check steer" || launch) {
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        const effects = yield* outbox.listByCommandId(CommandId.make("other-session-message"));
        assert.isTrue(
          effects.some(
            (effect) =>
              effect.request.type === "provider-turn.steer" && effect.status === "succeeded",
          ),
        );
      }
      yield* orchestrator.dispatch({
        type: "runtime-request.respond",
        commandId: CommandId.make("answer"),
        threadId,
        requestId: request.id,
        answers: draftAnswers,
      });
      yield* worker.drain();
      assert.deepEqual(yield* Fiber.join(permission!), {
        behavior: "allow",
        updatedInput: {
          questions: [
            {
              header: "Target",
              question: "Choose a target",
              options: [
                { label: "Staging", description: "Test target" },
                { label: "Production", description: "Live target" },
              ],
              multiSelect: false,
            },
          ],
          answers: { "Choose a target": "Staging" },
        },
        toolUseID: "question-question-steer",
      });
      const finish = (runId: RunId) =>
        watch(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === runId &&
            event.payload.status === "completed",
        );
      const finished = yield* finish(parent.id);
      yield* Queue.offer(sdkMessages, toolResult("build", false));
      for (const id of statusIds) yield* Queue.offer(sdkMessages, toolResult(id, false));
      yield* Queue.offer(sdkMessages, result("parent-completed", false));
      yield* Fiber.join(finished);
      yield* worker.drain();
      yield* orchestrator.resumeQueuedRuns;
      yield* worker.drain();
      let deliveriesAfterRun = queued;
      if (delivery === "heartbeat") {
        const admitted = yield* heartbeat();
        assert.equal((yield* heartbeat()).sequence, admitted.sequence);
        yield* worker.drain();
        deliveriesAfterRun = (yield* orchestrator.getThreadProjection(threadId)).runs.filter(
          (run) => run.userMessageId === "heartbeat:question",
        );
        assert.lengthOf(deliveriesAfterRun, 1);
      }
      for (const [index, run] of deliveriesAfterRun.entries()) {
        assert.lengthOf(offers, index + 2);
        const content = JSON.stringify(offers[index + 1]!.message.content);
        if (
          goalText === undefined &&
          !launch &&
          delivery !== "linked child question" &&
          delivery !== "heartbeat"
        ) {
          assert.include(content, "the agent in T3 thread");
          assert.include(content, "thread:sender");
        }
        assert.include(content, `${messageText}${index === 0 ? "" : "-second"}`);
        if (index === 0) assert.notInclude(content, "-second");
        const nextFinished = yield* finish(run.id);
        yield* Queue.offer(sdkMessages, result(`queued-completed-${index}`, false));
        yield* Fiber.join(nextFinished);
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();
      }
      yield* orchestrator.resumeQueuedRuns;
      yield* worker.drain();
      assert.lengthOf(offers, deliveriesAfterRun.length + offersBeforeQuestion);
      const final = yield* orchestrator.getThreadProjection(threadId);
      assert.isFalse(final.turnItems.some((item) => item.type === "error"));
      const message = final.messages.filter((row) => row.id.startsWith("other-session-message"));
      if (delivery === "linked child question") {
        assert.lengthOf(
          final.messages.filter((row) => row.id === "message:remote-question:child:question"),
          1,
        );
      } else if (queued.length > 0) {
        assert.lengthOf(message, queued.length);
        for (const row of message) {
          assert.equal(row.createdBy, "agent");
          assert.equal(
            row.creationSource,
            delivery === "delegated completion wake" || launch ? "server" : "mcp",
          );
          assert.equal(row.senderThreadId, launch ? undefined : ThreadId.make("thread:sender"));
        }
      }
    }).pipe(
      Effect.provide(
        ProviderReplayHarness.layerWithRegistry(
          { name: "claude-automatic-delivery" },
          ProviderAdapterRegistry.layerSingle(adapter),
          { runEffectWorker: false },
        ),
      ),
    );
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
        McpProviderSessions.layer,
        NodeServices.layer,
        NodeCrypto.layer,
      ),
    ),
  ),
);
