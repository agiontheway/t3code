import { RemoteDelegation } from "../../../peer/RemoteDelegation.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as ServerConfig from "../../../config.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  NodeId,
  EventId,
  ProjectId,
  ProviderThreadId,
  ProviderTurnId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  type CrossProviderAgentCatalogOutput,
  type CrossProviderAgentErrorOutput,
  type CrossProviderAgentResultOutput,
  type CrossProviderAgentSpawnOutput,
  type CrossProviderAgentWaitOutput,
} from "@t3tools/contracts/crossProviderAgent";
import { type ModelCapabilities } from "@t3tools/contracts/model";
import { type ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { type ServerProvider } from "@t3tools/contracts/server";
import { type ServerSettings } from "@t3tools/contracts/settings";
import { withMessageReferences } from "../../../orchestration-v2/NotificationMailbox.ts";
import { AcpProviderCapabilities } from "@t3tools/provider-acp/server/adapter";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { McpSchema, McpServer } from "effect/ai";

import { ClaudeProviderCapabilities } from "../../../orchestration-v2/Adapters/ClaudeAdapterSupport.ts";
import { CodexProviderCapabilities } from "../../../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as EventSink from "../../../orchestration-v2/EventSink.ts";
import * as CommandReceiptStore from "../../../orchestration-v2/CommandReceiptStore.ts";
import * as DelegationGrants from "../../../orchestration-v2/fork/DelegationGrants.ts";
import * as DelegationPolicy from "../../../orchestration-v2/fork/DelegationPolicy.ts";
import * as Orchestrator from "../../../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../../../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../../../testkit/ProviderReplayHarness.ts";
import * as ThreadLaunchService from "../../../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import DelegationGrantsMigration from "../../../persistence/ForkMigrations/004_DelegationGrants.ts";
import AliasOwnedChildrenMigration from "../../../persistence/ForkMigrations/005_AliasOwnedChildren.ts";
import * as SqlitePersistence from "../../../persistence/Sqlite.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ProviderRegistryMock from "../../../provider/testUtils/providerRegistryMock.ts";
import * as ScheduledTaskService from "../../../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../../../secrets/SecretRequests.ts";
import * as ServerSettingsService from "../../../serverSettings.ts";
import * as GitVcsDriver from "../../../vcs/GitVcsDriver.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as OrchestratorMcpService from "../../OrchestratorMcpService.ts";

const CLAUDE = ProviderInstanceId.make("claudeAgent");
const CODEX = ProviderInstanceId.make("codex");
const CODEX_WORK = ProviderInstanceId.make("codex-work");
const CODEX_API_KEY = ProviderInstanceId.make("codex-openrouter");
const ANTIGRAVITY = ProviderInstanceId.make("antigravity");
const CURSOR = ProviderInstanceId.make("cursor");
const PROJECT_ID = ProjectId.make("project:xp-agent");
const ROOT = ThreadId.make("thread:xp-root");

/** Turns whose prompt starts with this stay running until interrupted. */
const KEEP_RUNNING = "Keep running:";
/** Turns whose prompt starts with this answer, then fail. */
const FAIL = "Fail:";

/** Effort choices the way each driver's catalog describes them. */
const EFFORT_CAPABILITIES: Record<string, ModelCapabilities> = {
  claudeAgent: {
    optionDescriptors: [
      {
        id: "effort",
        label: "Effort",
        type: "select",
        options: [
          { id: "low", label: "Low" },
          { id: "medium", label: "Medium" },
          { id: "high", label: "High", isDefault: true },
          { id: "max", label: "Max" },
        ],
      },
    ],
  },
  antigravity: {
    optionDescriptors: [
      {
        id: "thought_level",
        label: "Thinking",
        type: "select",
        options: [
          { id: "low", label: "Low", isDefault: true },
          { id: "high", label: "High" },
        ],
        currentValue: "low",
      },
    ],
  },
  codex: {
    optionDescriptors: [
      {
        id: "reasoningEffort",
        label: "Reasoning",
        type: "select",
        options: [
          { id: "low", label: "Low" },
          { id: "medium", label: "Medium", isDefault: true },
          { id: "high", label: "High" },
          { id: "xhigh", label: "Extra high" },
        ],
        currentValue: "medium",
      },
    ],
  },
};

const provider = (
  instanceId: ProviderInstanceId,
  driver: string,
  models: ReadonlyArray<string>,
  overrides?: Partial<ServerProvider>,
): ServerProvider => ({
  instanceId,
  driver: ProviderDriverKind.make(driver),
  displayName: `${instanceId} display`,
  enabled: true,
  installed: true,
  version: "1.0.0",
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: "2026-09-07T00:00:00.000Z",
  models: models.map((slug) => ({
    slug,
    name: slug.toUpperCase(),
    isCustom: false,
    capabilities:
      slug === "gemini-4-neon" ? { optionDescriptors: [] } : (EFFORT_CAPABILITIES[driver] ?? null),
  })),
  slashCommands: [],
  skills: [],
  ...overrides,
});

const DEFAULT_PROVIDERS: ReadonlyArray<ServerProvider> = [
  provider(CLAUDE, "claudeAgent", ["claude-haiku-4-5", "claude-fable-5-1"]),
  provider(CODEX, "codex", ["gpt-5.6-sol", "gpt-5.6-luna"]),
  provider(CODEX_WORK, "codex", ["gpt-5.6-sol"], { auth: { status: "unauthenticated" } }),
  // API-key backed instances report `unknown`, never `authenticated`.
  provider(CODEX_API_KEY, "codex", ["glm-5.3-flash"], {
    auth: { status: "unknown" },
    models: [{ slug: "glm-5.3-flash", name: "GLM", isCustom: false, capabilities: null }],
  }),
  provider(CURSOR, "cursor", ["composer-1"]),
  provider(ANTIGRAVITY, "antigravity", ["gemini-3.1-pro", "gemini-4-neon"]),
];

/** What a scripted child turn answers, and an optional gate it waits on before answering. */
interface TurnScript {
  queueCompletions?: boolean;
  readonly responses: Map<string, string>;
  readonly gates: Map<string, Deferred.Deferred<void>>;
  readonly sessionSelections: Map<ThreadId, ModelSelection>;
}

function unsupported(driver: ProviderDriverKind, detail: string) {
  return Effect.fail(new ProviderAdapter.ProviderAdapterProtocolError({ driver, detail }));
}

/**
 * A provider that answers each turn from the script: `Keep running:` turns stay active until
 * interrupted, gated turns answer once their gate opens, the rest answer at once.
 */
function scriptedAdapter(input: {
  readonly instanceId: ProviderInstanceId;
  readonly driver: ProviderDriverKind;
  readonly capabilities: OrchestrationV2ProviderCapabilities;
  readonly script: TurnScript;
}): ProviderAdapter.ProviderAdapter["Service"] {
  return {
    instanceId: input.instanceId,
    driver: input.driver,
    getCapabilities: () => Effect.succeed(input.capabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (sessionInput) =>
      Effect.gen(function* () {
        input.script.sessionSelections.set(sessionInput.threadId, sessionInput.modelSelection);
        const events = yield* PubSub.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const now = yield* DateTime.now;
        const providerSession: OrchestrationV2ProviderSession = {
          id: sessionInput.providerSessionId,
          driver: input.driver,
          providerInstanceId: input.instanceId,
          status: "ready",
          cwd: sessionInput.runtimePolicy.cwd ?? process.cwd(),
          model: sessionInput.modelSelection.model,
          capabilities: input.script.queueCompletions
            ? {
                ...input.capabilities,
                turns: { ...input.capabilities.turns, supportsActiveSteering: false },
              }
            : input.capabilities,
          createdAt: now,
          updatedAt: now,
          lastError: null,
        };
        const publish = (providerEvents: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) =>
          Effect.forEach(providerEvents, (event) => PubSub.publish(events, event), {
            discard: true,
          });
        const turnInputs = new Map<ProviderTurnId, ProviderAdapter.ProviderAdapterTurnInput>();
        const providerTurn = (
          turnInput: ProviderAdapter.ProviderAdapterTurnInput,
          providerTurnId: ProviderTurnId,
          status: "running" | "completed" | "failed" | "interrupted",
          at: DateTime.Utc,
        ): ProviderAdapter.ProviderAdapterEvent => ({
          type: "provider_turn.updated",
          driver: input.driver,
          providerTurn: {
            id: providerTurnId,
            providerThreadId: turnInput.providerThread.id,
            nodeId: turnInput.rootNodeId,
            runAttemptId: turnInput.attemptId,
            nativeTurnRef: {
              driver: input.driver,
              nativeId: `native-turn:${turnInput.threadId}:${turnInput.runOrdinal}`,
              strength: "strong",
            },
            ordinal: turnInput.providerTurnOrdinal,
            status,
            startedAt: at,
            completedAt: status === "running" ? null : at,
          },
        });
        const complete = (
          turnInput: ProviderAdapter.ProviderAdapterTurnInput,
          providerTurnId: ProviderTurnId,
        ) =>
          Effect.gen(function* () {
            const at = yield* DateTime.now;
            const text = turnInput.message.text.replace(/^\[T3 Code: the agent[^\n]*\]\n\n/, "");
            const failed = text.startsWith(FAIL);
            yield* publish([
              providerTurn(turnInput, providerTurnId, failed ? "failed" : "completed", at),
              {
                type: "turn_item.updated",
                driver: input.driver,
                turnItem: {
                  id: TurnItemId.make(
                    `turn-item:${turnInput.threadId}:${turnInput.runOrdinal}:assistant`,
                  ),
                  threadId: turnInput.threadId,
                  runId: turnInput.runId,
                  nodeId: turnInput.rootNodeId,
                  providerThreadId: turnInput.providerThread.id,
                  providerTurnId,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: turnInput.runOrdinal * 100 + 1,
                  status: "completed",
                  title: null,
                  startedAt: at,
                  completedAt: at,
                  updatedAt: at,
                  type: "assistant_message",
                  messageId: MessageId.make(
                    `message:${turnInput.threadId}:${turnInput.runOrdinal}:assistant`,
                  ),
                  text: input.script.responses.get(text) ?? `done: ${text}`,
                  streaming: false,
                },
              },
              failed
                ? {
                    type: "turn.terminal",
                    driver: input.driver,
                    providerThreadId: turnInput.providerThread.id,
                    providerTurnId,
                    runOrdinal: turnInput.runOrdinal,
                    status: "failed",
                    failureItemOrdinal: turnInput.runOrdinal * 100 + 2,
                    failure: makeProviderFailure({
                      message: "Simulated provider failure.",
                      code: "simulated_failure",
                      class: "provider_error",
                    }),
                    threadDisposition: "reusable",
                  }
                : {
                    type: "turn.terminal",
                    driver: input.driver,
                    providerThreadId: turnInput.providerThread.id,
                    providerTurnId,
                    runOrdinal: turnInput.runOrdinal,
                    status: "completed",
                    failure: null,
                    threadDisposition: "reusable",
                  },
            ]);
          });

        return {
          instanceId: input.instanceId,
          driver: input.driver,
          providerSessionId: sessionInput.providerSessionId,
          providerSession,
          prefersMessageReferences:
            input.script.queueCompletions === true && input.driver === "codex",
          events: Stream.fromPubSub(events),
          ensureThread: (threadInput) =>
            Effect.gen(function* () {
              const createdAt = yield* DateTime.now;
              const nativeThreadId = `${input.driver}:${threadInput.threadId}`;
              return {
                id: ProviderThreadId.make(`provider-thread:${nativeThreadId}`),
                driver: input.driver,
                providerInstanceId: input.instanceId,
                providerSessionId: sessionInput.providerSessionId,
                appThreadId: threadInput.threadId,
                ownerNodeId: null,
                nativeThreadRef: {
                  driver: input.driver,
                  nativeId: nativeThreadId,
                  strength: "strong",
                },
                nativeConversationHeadRef: null,
                status: "idle",
                firstRunOrdinal: null,
                lastRunOrdinal: null,
                handoffIds: [],
                forkedFrom: null,
                createdAt,
                updatedAt: createdAt,
              } satisfies OrchestrationV2ProviderThread;
            }),
          resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
          startTurn: (turnInput) =>
            Effect.gen(function* () {
              const providerTurnId = ProviderTurnId.make(
                `provider-turn:${input.instanceId}:${turnInput.threadId}:${turnInput.runOrdinal}`,
              );
              turnInputs.set(providerTurnId, turnInput);
              yield* publish([
                providerTurn(turnInput, providerTurnId, "running", yield* DateTime.now),
              ]);
              const text = turnInput.message.text.replace(/^\[T3 Code: the agent[^\n]*\]\n\n/, "");
              if (text.startsWith(KEEP_RUNNING)) return;
              const gate = input.script.gates.get(text);
              if (gate === undefined) return yield* complete(turnInput, providerTurnId);
              yield* Effect.forkDetach(
                Deferred.await(gate).pipe(Effect.andThen(complete(turnInput, providerTurnId))),
              );
            }),
          steerTurn: () => Effect.void,
          interruptTurn: ({ providerThread, providerTurnId }) =>
            Effect.gen(function* () {
              const turnInput = turnInputs.get(providerTurnId);
              const at = yield* DateTime.now;
              yield* publish([
                ...(turnInput === undefined
                  ? []
                  : [providerTurn(turnInput, providerTurnId, "interrupted", at)]),
                {
                  type: "turn.terminal",
                  driver: input.driver,
                  providerThreadId: providerThread.id,
                  providerTurnId,
                  runOrdinal: turnInput?.runOrdinal ?? 1,
                  status: "interrupted",
                  failure: null,
                  threadDisposition: "reusable",
                },
              ]);
            }),
          respondToRuntimeRequest: () => Effect.void,
          readThreadSnapshot: () => unsupported(input.driver, "unused"),
          rollbackThread: () => unsupported(input.driver, "unused"),
          forkThread: () => unsupported(input.driver, "unused"),
        };
      }),
  };
}

const mcpClient = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "xp-agent-test", version: "1.0.0" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "xp-agent-test", version: "1.0.0" },
  },
  getClient: Effect.die("unused"),
});

/** The credential the session manager mints for a thread allowed to use the aliases. */
const threadScope = (
  threadId: ThreadId,
  providerInstanceId: ProviderInstanceId,
  capabilities: ReadonlyArray<McpInvocationContext.McpCapability> = [
    "orchestration",
    "delegation",
    "crossProviderAgents",
  ],
): McpInvocationContext.McpInvocationScope => ({
  environmentId: EnvironmentId.make("environment:xp-agent"),
  requestNamespace: `provider-session:${threadId}`,
  thread: { threadId, providerSessionId: `provider-session:${threadId}`, providerInstanceId },
  client: undefined,
  capabilities: new Set(capabilities),
  issuedAt: 1,
});

const makeLayer = (input: {
  readonly cwd: string;
  readonly script: TurnScript;
  readonly settings?: Partial<ServerSettings>;
  readonly providers?: ReadonlyArray<ServerProvider>;
  /** Run upstream's continuation worker, so child completions wake their parents. */
  readonly deliverWakes?: boolean;
}) => {
  const providers = input.providers ?? DEFAULT_PROVIDERS;
  const layerRegistry = ProviderAdapterRegistry.layerFromAdapters(
    providers
      .filter((candidate) => ["claudeAgent", "codex", "antigravity"].includes(candidate.driver))
      .filter((candidate) => candidate.instanceId !== CODEX_WORK)
      .map((candidate) =>
        scriptedAdapter({
          instanceId: candidate.instanceId,
          driver: candidate.driver,
          capabilities:
            candidate.driver === "antigravity"
              ? AcpProviderCapabilities
              : candidate.driver === "codex"
                ? CodexProviderCapabilities
                : ClaudeProviderCapabilities,
          script: input.script,
        }),
      ),
  );
  const layerSettings = ServerSettingsService.layerTest({
    enableCrossProviderAgentAccess: true,
    // Custom instances are enabled once configured, as they are in a real environment.
    providerInstances: {
      [CODEX_WORK]: { driver: ProviderDriverKind.make("codex") },
      [CODEX_API_KEY]: { driver: ProviderDriverKind.make("codex") },
      [ANTIGRAVITY]: { driver: ProviderDriverKind.make("antigravity"), enabled: true },
    },
    ...input.settings,
  });
  // The parent wake is upstream's; most tests only need its offer to land somewhere.
  const layerContinuations =
    input.deliverWakes === true
      ? ProviderContinuationRequests.layer
      : Layer.succeed(ProviderContinuationRequests.ProviderContinuationRequests, {
          offer: () => Effect.void,
          take: Effect.never,
        });
  const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
    {
      name: "cross-provider-agent-toolkit",
      runtimePolicyOverride: {
        cwd: input.cwd,
        approvalPolicy: "never",
        sandboxPolicy: { type: "readOnly", access: { type: "fullAccess" }, networkAccess: false },
      },
    },
    layerRegistry,
    {
      continuationRequests: layerContinuations,
      // The orchestrator builds the parent wake from the same access toggle and output cap.
      settings: {
        enableCrossProviderAgentAccess: input.settings?.enableCrossProviderAgentAccess ?? true,
        ...(input.settings?.crossProviderAgentOutputCapChars === undefined
          ? {}
          : { crossProviderAgentOutputCapChars: input.settings.crossProviderAgentOutputCapChars }),
      },
    },
  );
  const layerOrchestration = Layer.merge(
    layerOrchestrator,
    ThreadManagementService.layer.pipe(
      Layer.provide(layerOrchestrator),
      Layer.provide(layerSettings),
      Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory))),
    ),
  );
  const layerGrants = Layer.mergeAll(
    DelegationGrants.layer,
    Layer.effectDiscard(Effect.andThen(DelegationGrantsMigration, AliasOwnedChildrenMigration)),
  ).pipe(Layer.provide(NodeSqliteClient.layer({ filename: ":memory:" })));
  return Layer.merge(
    McpHttpServer.layerCrossProviderAgentToolkit,
    // Native delegate_task, for children the aliases did not spawn.
    OrchestratorMcpService.layer.pipe(Layer.provide(Layer.mock(RemoteDelegation)({}))),
  ).pipe(
    Layer.provide(Layer.mock(RemoteDelegation)({})),
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    Layer.provideMerge(layerOrchestration),
    Layer.provideMerge(DelegationPolicy.layer.pipe(Layer.provideMerge(layerGrants))),
    Layer.provide(layerRegistry),
    Layer.provide(ProviderRegistryMock.layer(providers)),
    Layer.provideMerge(layerSettings),
    Layer.provide(Layer.mock(ThreadLaunchService.ThreadLaunchService)({})),
    Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
    Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
    Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
    Layer.provide(
      Layer.mock(ProjectService.ProjectService)({
        workspaceScanDirectory: (cwd) => Effect.succeed(cwd),
      }),
    ),
    Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-delegation-" })),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );
};

/** Runs `body` against a fresh environment; the live clock drives the provider turns. */
const withEnvironment = <A, E>(
  options: {
    readonly settings?: Partial<ServerSettings>;
    readonly providers?: ReadonlyArray<ServerProvider>;
    readonly deliverWakes?: boolean;
  },
  body: (
    script: TurnScript,
    cwd: string,
  ) => Effect.Effect<A, E, Layer.Success<ReturnType<typeof makeLayer>> | Scope.Scope>,
) =>
  Effect.scoped(
    Effect.gen(function* () {
      const cwd = yield* checkpointWorkspace("cross-provider-agent-toolkit");
      const script: TurnScript = {
        responses: new Map(),
        gates: new Map(),
        sessionSelections: new Map(),
      };
      return yield* body(script, cwd).pipe(Effect.provide(makeLayer({ cwd, script, ...options })));
    }),
  );

const callTool = (
  scope: McpInvocationContext.McpInvocationScope,
  name: string,
  args: Record<string, unknown>,
) =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    return yield* server
      .callTool({ name, arguments: args })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, mcpClient),
      );
  });

const textOf = (result: McpSchema.CallToolResult) => {
  const content = result.content[0];
  return content?.type === "text" ? content.text : "";
};

/** A successful call's structured output. */
const succeeded = <A>(result: McpSchema.CallToolResult): A => {
  assert.notStrictEqual(result.isError, true, textOf(result));
  return result.structuredContent as A;
};

/** A fork error result with the expected code. */
const failedWith = (
  result: McpSchema.CallToolResult,
  code: CrossProviderAgentErrorOutput["error"]["code"],
): CrossProviderAgentErrorOutput => {
  assert.strictEqual(result.isError, true, textOf(result));
  const output = JSON.parse(textOf(result)) as CrossProviderAgentErrorOutput;
  assert.strictEqual(output.error?.code, code, textOf(result));
  return output;
};

/**
 * Resolves once the thread's projection satisfies `predicate`. Projections commit with their
 * events, so the projection is re-read on each event the thread records after the cursor.
 */
const awaitProjection = (
  threadId: ThreadId,
  predicate: (projection: OrchestrationV2ThreadProjection) => boolean,
) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const afterSequence = yield* orchestrator.getThreadEventSequence(threadId);
    const holds = Effect.map(orchestrator.getThreadProjection(threadId), predicate);
    if (yield* holds) return;
    yield* orchestrator.streamStoredEventsFrom({ threadId, afterSequence }).pipe(
      Stream.mapEffect(() => holds),
      Stream.filter((satisfied) => satisfied),
      Stream.runHead,
    );
  });

/** A top-level thread whose own turn stays running, so it may act as a caller. */
const seedRoot = (
  cwd: string,
  input: { readonly threadId?: ThreadId; readonly modelSelection?: ModelSelection } = {},
) =>
  Effect.gen(function* () {
    const threadId = input.threadId ?? ROOT;
    const modelSelection = input.modelSelection ?? {
      instanceId: CLAUDE,
      model: "claude-fable-5-1",
    };
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* orchestrator.dispatch({
      type: "thread.create",
      createdBy: "user",
      creationSource: "web",
      commandId: CommandId.make(`command:${threadId}:create`),
      threadId,
      projectId: PROJECT_ID,
      title: "Root",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: cwd,
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      createdBy: "user",
      creationSource: "web",
      commandId: CommandId.make(`command:${threadId}:start`),
      threadId,
      messageId: MessageId.make(`message:${threadId}:start`),
      text: `${KEEP_RUNNING} orchestrate`,
      attachments: [],
      modelSelection,
      dispatchMode: { type: "start_immediately" },
    });
    yield* waitUntilRunning(threadId);
    return threadScope(threadId, modelSelection.instanceId);
  });

const waitUntilRunning = (threadId: ThreadId) =>
  awaitProjection(threadId, (projection) =>
    projection.providerTurns.some((turn) => turn.status === "running"),
  );

const spawn = (scope: McpInvocationContext.McpInvocationScope, args: Record<string, unknown>) =>
  Effect.map(callTool(scope, "agent_spawn", args), succeeded<CrossProviderAgentSpawnOutput>);

const waitFor = (
  scope: McpInvocationContext.McpInvocationScope,
  args: { readonly childIds: ReadonlyArray<string>; readonly timeoutSeconds?: number },
) => Effect.map(callTool(scope, "agent_wait", args), succeeded<CrossProviderAgentWaitOutput>);

const childShell = (childId: string) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const shell = yield* orchestrator.getThreadShell(ThreadId.make(childId));
    assert.isNotNull(shell);
    return shell!;
  });

describe("cross-provider agent toolkit", () => {
  it.live("catalog lists eligible routes exactly and flags the caller's own instance", () =>
    withEnvironment({}, (_script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const output = succeeded<CrossProviderAgentCatalogOutput>(
          yield* callTool(root, "agent_catalog", {}),
        );
        assert.deepStrictEqual(
          output.routes.map((route) => [route.providerInstanceId, route.isCallerInstance]),
          [
            [CLAUDE, true],
            [CODEX, false],
            [CODEX_API_KEY, false],
            [ANTIGRAVITY, false],
          ],
        );
        assert.deepStrictEqual(
          output.routes[1]?.models.map((model) => model.slug),
          ["gpt-5.6-sol", "gpt-5.6-luna"],
        );
        assert.strictEqual(output.routes[1]?.driver, "codex");
        assert.strictEqual(output.routes[1]?.displayName, "codex display");
        assert.deepStrictEqual(output.routes[0]?.models[0]?.effortLevels, [
          "low",
          "medium",
          "high",
          "max",
        ]);
        assert.deepStrictEqual(output.routes[1]?.models[0]?.effortLevels, [
          "low",
          "medium",
          "high",
          "xhigh",
        ]);
        assert.deepStrictEqual(
          output.routes.find((route) => route.providerInstanceId === ANTIGRAVITY)?.models,
          [
            { slug: "gemini-3.1-pro", name: "GEMINI-3.1-PRO", effortLevels: ["low", "high"] },
            { slug: "gemini-4-neon", name: "GEMINI-4-NEON", effortLevels: [] },
          ],
        );
        assert.strictEqual(output.maxDepth, 2);
        assert.strictEqual(output.callerDepth, 0);
        // An API-key instance is spawnable; only an explicit sign-out excludes one.
        yield* spawn(root, {
          providerInstanceId: CODEX_API_KEY,
          model: "glm-5.3-flash",
          prompt: "use the key-backed instance",
        });
      }),
    ),
  );

  it.live("catalog honours explicit routes and model allowlists", () =>
    withEnvironment(
      {
        settings: {
          crossProviderAgentRoutes: {
            [CODEX]: { enabled: true, models: ["gpt-5.6-luna"] },
            [CLAUDE]: { enabled: false, models: [] },
          },
        },
      },
      (_script, cwd) =>
        Effect.gen(function* () {
          const root = yield* seedRoot(cwd);
          const output = succeeded<CrossProviderAgentCatalogOutput>(
            yield* callTool(root, "agent_catalog", {}),
          );
          assert.deepStrictEqual(
            output.routes.map((route) => [
              route.providerInstanceId,
              route.models.map((model) => model.slug),
            ]),
            [[CODEX, ["gpt-5.6-luna"]]],
          );
          failedWith(
            yield* callTool(root, "agent_spawn", {
              providerInstanceId: ANTIGRAVITY,
              model: "gemini-3.1-pro",
              prompt: "not an explicit route",
            }),
            "route_not_eligible",
          );
          failedWith(
            yield* callTool(root, "agent_spawn", {
              providerInstanceId: CODEX,
              model: "gpt-5.6-sol",
              prompt: "not on the allowlist",
            }),
            "model_not_offered",
          );
        }),
    ),
  );

  it.live.each([
    { enabled: false },
    { installed: false },
    { auth: { status: "unauthenticated" as const } },
  ])("catalog excludes an unavailable Antigravity instance: %j", (overrides) =>
    withEnvironment(
      {
        providers: DEFAULT_PROVIDERS.map((entry) =>
          entry.instanceId === ANTIGRAVITY ? { ...entry, ...overrides } : entry,
        ),
      },
      (_script, cwd) =>
        Effect.gen(function* () {
          const root = yield* seedRoot(cwd);
          const output = succeeded<CrossProviderAgentCatalogOutput>(
            yield* callTool(root, "agent_catalog", {}),
          );
          assert.isFalse(output.routes.some((route) => route.providerInstanceId === ANTIGRAVITY));
          failedWith(
            yield* callTool(root, "agent_spawn", {
              providerInstanceId: ANTIGRAVITY,
              model: "gemini-3.1-pro",
              prompt: "unavailable",
            }),
            overrides.enabled === false
              ? "instance_disabled"
              : overrides.installed === false
                ? "route_not_eligible"
                : "instance_unauthenticated",
          );
        }),
    ),
  );

  it.live("Antigravity routes enforce exact model ids and explicit model allowlists", () =>
    withEnvironment(
      {
        settings: {
          crossProviderAgentRoutes: {
            [ANTIGRAVITY]: { enabled: true, models: ["gemini-4-neon"] },
          },
        },
      },
      (_script, cwd) =>
        Effect.gen(function* () {
          const root = yield* seedRoot(cwd);
          const catalog = succeeded<CrossProviderAgentCatalogOutput>(
            yield* callTool(root, "agent_catalog", {}),
          );
          assert.deepStrictEqual(
            catalog.routes.map((route) => [
              route.providerInstanceId,
              route.models.map((entry) => entry.slug),
            ]),
            [[ANTIGRAVITY, ["gemini-4-neon"]]],
          );
          for (const model of ["gemini-3.1-pro", "Gemini 4 Neon"]) {
            failedWith(
              yield* callTool(root, "agent_spawn", {
                providerInstanceId: ANTIGRAVITY,
                model,
                prompt: "not offered",
              }),
              "model_not_offered",
            );
          }
          yield* spawn(root, {
            providerInstanceId: ANTIGRAVITY,
            model: "gemini-4-neon",
            prompt: "allowed",
          });
        }),
    ),
  );

  it.live("Antigravity remains a target only and cannot be granted orchestration", () =>
    withEnvironment({}, (_script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const rejected = failedWith(
          yield* callTool(root, "agent_spawn", {
            providerInstanceId: ANTIGRAVITY,
            model: "gemini-3.1-pro",
            prompt: "delegate further",
            allowOrchestration: true,
          }),
          "invalid_input",
        );
        assert.include(rejected.error.message, "cannot receive orchestration tools");
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        assert.deepStrictEqual((yield* orchestrator.getThreadProjection(ROOT)).subagents, []);
        const antigravityCaller = yield* seedRoot(cwd, {
          threadId: ThreadId.make("thread:xp-antigravity-caller"),
          modelSelection: { instanceId: ANTIGRAVITY, model: "gemini-3.1-pro" },
        });
        const callerError = failedWith(
          yield* callTool(antigravityCaller, "agent_catalog", {}),
          "unsupported_caller",
        );
        assert.strictEqual(
          callerError.error.message,
          "Only Claude and Codex threads can use cross-provider agent tools.",
        );
        failedWith(
          yield* callTool(antigravityCaller, "agent_spawn", {
            providerInstanceId: CODEX,
            model: "gpt-5.6-sol",
            prompt: "cannot call",
          }),
          "unsupported_caller",
        );
      }),
    ),
  );

  it.live(
    "Antigravity spawn passes explicit, inherited and default thought_level through native delegation",
    () =>
      withEnvironment({}, (_script, cwd) =>
        Effect.gen(function* () {
          const root = yield* seedRoot(cwd);
          const target = { providerInstanceId: ANTIGRAVITY, model: "gemini-3.1-pro" };
          const explicit = yield* spawn(root, {
            ...target,
            prompt: "explicit high",
            effort: "high",
            allowOrchestration: false,
          });
          assert.deepStrictEqual((yield* childShell(explicit.childId)).modelSelection.options, [
            { id: "thought_level", value: "high" },
          ]);
          for (const parentEffort of ["high", "max"]) {
            const parent = yield* seedRoot(cwd, {
              threadId: ThreadId.make(`thread:xp-antigravity-${parentEffort}`),
              modelSelection: {
                instanceId: CLAUDE,
                model: "claude-fable-5-1",
                options: [{ id: "effort", value: parentEffort }],
              },
            });
            const child = yield* spawn(parent, { ...target, prompt: `inherit ${parentEffort}` });
            assert.deepStrictEqual((yield* childShell(child.childId)).modelSelection.options, [
              { id: "thought_level", value: parentEffort === "high" ? "high" : "low" },
            ]);
          }
          const unsupported = failedWith(
            yield* callTool(root, "agent_spawn", {
              ...target,
              prompt: "unsupported",
              effort: "max",
            }),
            "invalid_input",
          );
          assert.include(unsupported.error.message, "offered: low, high");
          const plainTarget = { providerInstanceId: ANTIGRAVITY, model: "gemini-4-neon" };
          const plain = yield* spawn(root, { ...plainTarget, prompt: "no effort" });
          assert.isUndefined((yield* childShell(plain.childId)).modelSelection.options);
          const noEffort = failedWith(
            yield* callTool(root, "agent_spawn", {
              ...plainTarget,
              prompt: "unoffered effort",
              effort: "high",
            }),
            "invalid_input",
          );
          assert.include(noEffort.error.message, "has no effort setting; omit effort");
        }),
      ),
  );

  // fork: every supported harness, including a Codex proxy, can target its own instance.
  const sameInstanceSelections = [
    { instanceId: CLAUDE, model: "claude-fable-5-1" },
    { instanceId: CODEX, model: "gpt-5.6-sol" },
    { instanceId: CODEX_API_KEY, model: "glm-5.3-flash" },
  ];
  it.live.each(sameInstanceSelections)(
    "catalog includes the caller's eligible $instanceId instance",
    (modelSelection) =>
      withEnvironment({}, (_script, cwd) =>
        Effect.gen(function* () {
          const root = yield* seedRoot(cwd, { modelSelection });
          const catalog = succeeded<CrossProviderAgentCatalogOutput>(
            yield* callTool(root, "agent_catalog", {}),
          );
          const ownRoutes = catalog.routes.filter((route) => route.isCallerInstance);
          assert.strictEqual(ownRoutes.length, 1);
          assert.strictEqual(ownRoutes[0]?.providerInstanceId, modelSelection.instanceId);
          assert.include(
            ownRoutes[0]!.models.map((model) => model.slug),
            modelSelection.model,
          );
        }),
      ),
  );

  it.live.each(sameInstanceSelections)(
    "same-instance $instanceId spawn creates owned children within the depth cap",
    (modelSelection) =>
      withEnvironment({}, (_script, cwd) =>
        Effect.gen(function* () {
          const root = yield* seedRoot(cwd, { modelSelection });
          const args = {
            providerInstanceId: modelSelection.instanceId,
            model: modelSelection.model,
            prompt: `${KEEP_RUNNING} same-instance work`,
          };
          const grants = yield* DelegationGrants.DelegationGrants;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          let caller = root;
          for (const callerDepth of [0, 1]) {
            const catalog = succeeded<CrossProviderAgentCatalogOutput>(
              yield* callTool(caller, "agent_catalog", {}),
            );
            assert.strictEqual(catalog.callerDepth, callerDepth);
            const handle = yield* spawn(caller, {
              ...args,
              allowOrchestration: callerDepth === 0,
            });
            assert.strictEqual(handle.providerInstanceId, modelSelection.instanceId);
            assert.strictEqual(handle.model, modelSelection.model);
            const childId = ThreadId.make(handle.childId);
            const child = yield* childShell(childId);
            assert.deepStrictEqual(child.lineage, {
              parentThreadId: caller.thread!.threadId,
              relationshipToParent: "subagent",
              rootThreadId: ROOT,
            });
            assert.strictEqual(child.modelSelection.instanceId, modelSelection.instanceId);
            assert.strictEqual(child.modelSelection.model, modelSelection.model);
            assert.deepInclude(Option.getOrThrow(yield* grants.read(childId)), {
              parentThreadId: caller.thread!.threadId,
              depth: catalog.callerDepth + 1,
              allowOrchestration: callerDepth === 0,
            });
            const parent = yield* orchestrator.getThreadProjection(caller.thread!.threadId);
            assert.deepInclude(
              parent.subagents.find((task) => task.id === handle.taskId),
              {
                origin: "app_owned",
                childThreadId: childId,
              },
            );
            yield* waitUntilRunning(childId);
            failedWith(yield* callTool(caller, "agent_result", { childId }), "child_not_settled");
            caller = threadScope(childId, modelSelection.instanceId);
          }

          const leafCatalog = succeeded<CrossProviderAgentCatalogOutput>(
            yield* callTool(caller, "agent_catalog", {}),
          );
          assert.strictEqual(leafCatalog.callerDepth, leafCatalog.maxDepth);
          // Even a stale credential with orchestration granted cannot exceed maxDepth.
          failedWith(yield* callTool(caller, "agent_spawn", args), "depth_exceeded");
          assert.deepStrictEqual(
            (yield* orchestrator.getThreadProjection(caller.thread!.threadId)).subagents,
            [],
          );
        }),
      ),
  );

  it.live.each([
    { instanceId: CODEX, model: "gpt-5.6-sol", optionId: "reasoningEffort" },
    { instanceId: ANTIGRAVITY, model: "gemini-3.1-pro", optionId: "thought_level" },
  ])(
    "spawn creates an owned native $instanceId child with the fork shape, grant and inherited effort",
    ({ instanceId, model, optionId }) =>
      withEnvironment({}, (script, cwd) =>
        Effect.gen(function* () {
          const root = yield* seedRoot(cwd);
          script.responses.set("Review the risks.", "risk report");
          const handle = yield* spawn(root, {
            providerInstanceId: instanceId,
            model,
            prompt: "Review the risks.",
            title: "Risk review",
          });
          assert.deepStrictEqual(Object.keys(handle).sort(), [
            "childId",
            "model",
            "providerInstanceId",
            "status",
            "taskId",
          ]);
          assert.strictEqual(handle.providerInstanceId, instanceId);
          assert.strictEqual(handle.model, model);
          assert.strictEqual(handle.status, "running");

          const child = yield* childShell(handle.childId);
          assert.deepStrictEqual(child.lineage, {
            parentThreadId: ROOT,
            relationshipToParent: "subagent",
            rootThreadId: ROOT,
          });
          assert.strictEqual(child.title, "Risk review");
          assert.strictEqual(child.projectId, PROJECT_ID);
          assert.strictEqual(child.runtimeMode, "full-access");
          // fork: the parent default is inherited under the target driver's option id.
          assert.deepStrictEqual(child.modelSelection, {
            instanceId,
            model,
            options: [{ id: optionId, value: "high" }],
          });
          const grants = yield* DelegationGrants.DelegationGrants;
          const grant = yield* grants.read(ThreadId.make(handle.childId));
          assert.isTrue(Option.isSome(grant));
          assert.deepInclude(Option.getOrThrow(grant), {
            parentThreadId: ROOT,
            depth: 1,
            allowOrchestration: false,
          });

          const settled = yield* waitFor(root, { childIds: [handle.childId] });
          assert.deepStrictEqual(
            script.sessionSelections.get(ThreadId.make(handle.childId)),
            child.modelSelection,
          );
          assert.deepStrictEqual(settled.children, [
            {
              childId: handle.childId,
              settled: true,
              state: "completed",
              output: "risk report",
              truncated: false,
              totalChars: 11,
            },
          ]);
          // Without a title the child is named after the prompt's start.
          const untitled = yield* spawn(root, {
            providerInstanceId: instanceId,
            model,
            prompt:
              "  Summarize   the\nfindings for the release notes and flag anything that needs a migration.",
          });
          assert.strictEqual(
            (yield* childShell(untitled.childId)).title,
            "Summarize the findings for the release notes and flag anythi",
          );
        }),
      ),
  );

  it.live("wait bounds its inputs and accepts timeouts above the clamp", () =>
    withEnvironment({}, (_script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const tooMany = yield* Effect.flip(
          callTool(root, "agent_wait", { childIds: Array.from({ length: 33 }, () => "x") }),
        );
        assert.instanceOf(tooMany, McpSchema.InvalidParams);
        const tooLong = yield* Effect.flip(
          callTool(root, "agent_wait", { childIds: [], timeoutSeconds: 3601 }),
        );
        assert.instanceOf(tooLong, McpSchema.InvalidParams);
        assert.deepStrictEqual(
          (yield* waitFor(root, { childIds: [], timeoutSeconds: 3600 })).children,
          [],
        );
      }),
    ),
  );

  it.live("spawn fails closed on every route rule before creating anything", () =>
    withEnvironment({ settings: { crossProviderAgentMaxDepth: 1 } }, (_script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const base = { model: "gpt-5.6-sol", prompt: "x" };
        failedWith(
          yield* callTool(root, "agent_spawn", { ...base, providerInstanceId: CODEX_WORK }),
          "instance_unauthenticated",
        );
        failedWith(
          yield* callTool(root, "agent_spawn", {
            ...base,
            providerInstanceId: CURSOR,
            model: "composer-1",
          }),
          "route_not_eligible",
        );
        failedWith(
          yield* callTool(root, "agent_spawn", {
            ...base,
            providerInstanceId: "Codex Display Name",
          }),
          "route_not_eligible",
        );
        const modelError = failedWith(
          yield* callTool(root, "agent_spawn", {
            ...base,
            providerInstanceId: CODEX,
            model: "gpt-5.6-sol-ultra",
          }),
          "model_not_offered",
        );
        assert.strictEqual(modelError.error.providerInstanceId, CODEX);
        assert.strictEqual(modelError.error.model, "gpt-5.6-sol-ultra");
        const depthError = failedWith(
          yield* callTool(root, "agent_spawn", {
            ...base,
            providerInstanceId: CODEX,
            allowOrchestration: true,
          }),
          "depth_exceeded",
        );
        assert.strictEqual(depthError.error.providerInstanceId, CODEX);
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        assert.deepStrictEqual((yield* orchestrator.getThreadProjection(ROOT)).subagents, []);
      }),
    ),
  );

  it.live("spawn rejects a disabled instance and every tool is refused when access is off", () =>
    withEnvironment(
      {
        providers: [
          provider(CLAUDE, "claudeAgent", ["claude-fable-5-1"]),
          provider(CODEX, "codex", ["gpt-5.6-sol"], { enabled: false }),
          provider(CURSOR, "cursor", ["composer-1"]),
        ],
      },
      (_script, cwd) =>
        Effect.gen(function* () {
          const root = yield* seedRoot(cwd);
          const spawnArgs = { providerInstanceId: CODEX, model: "gpt-5.6-sol", prompt: "x" };
          failedWith(yield* callTool(root, "agent_spawn", spawnArgs), "instance_disabled");

          // A credential minted without the bit (a child never granted orchestration).
          const ungranted = threadScope(ROOT, CLAUDE, ["orchestration"]);
          failedWith(yield* callTool(ungranted, "agent_catalog", {}), "access_disabled");

          // Only Claude and Codex threads, and only threads, may call.
          const cursorThread = ThreadId.make("thread:xp-cursor");
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          yield* orchestrator.dispatch({
            type: "thread.create",
            createdBy: "user",
            creationSource: "web",
            commandId: CommandId.make("command:xp-cursor:create"),
            threadId: cursorThread,
            projectId: PROJECT_ID,
            title: "Cursor",
            modelSelection: { instanceId: CURSOR, model: "composer-1" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
          });
          failedWith(
            yield* callTool(threadScope(cursorThread, CURSOR), "agent_catalog", {}),
            "unsupported_caller",
          );
          failedWith(
            yield* callTool({ ...root, thread: undefined }, "agent_catalog", {}),
            "unsupported_caller",
          );

          const settings = yield* ServerSettingsService.ServerSettingsService;
          yield* settings.updateSettings({ enableCrossProviderAgentAccess: false });
          failedWith(yield* callTool(root, "agent_catalog", {}), "access_disabled");
          failedWith(yield* callTool(root, "agent_spawn", spawnArgs), "access_disabled");
          failedWith(yield* callTool(root, "agent_wait", { childIds: [] }), "access_disabled");
        }),
    ),
  );

  it.live("wait returns unsettled on timeout, then the capped output once the child settles", () =>
    withEnvironment({ settings: { crossProviderAgentOutputCapChars: 500 } }, (script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const prompt = "Write the long report.";
        const gate = yield* Deferred.make<void>();
        script.gates.set(prompt, gate);
        script.responses.set(prompt, "A".repeat(400) + "Z".repeat(400));
        const handle = yield* spawn(root, {
          providerInstanceId: CODEX,
          model: "gpt-5.6-sol",
          prompt,
        });

        const pending = yield* waitFor(root, { childIds: [handle.childId], timeoutSeconds: 0.05 });
        assert.deepStrictEqual(pending.children, [
          { childId: handle.childId, settled: false, state: "running" },
        ]);

        const waiting = yield* Effect.forkScoped(waitFor(root, { childIds: [handle.childId] }));
        yield* Deferred.succeed(gate, undefined);
        const settled = yield* Fiber.join(waiting);
        const entry = settled.children[0]!;
        assert.strictEqual(entry.settled, true);
        assert.strictEqual(entry.state, "completed");
        assert.strictEqual(entry.truncated, true);
        assert.strictEqual(entry.totalChars, 800);
        assert.isAtMost(entry.output!.length, 500);
        assert.match(entry.output!, /^A+\n\[…/u);
        assert.match(entry.output!, /…\]\nZ+$/u);
        assert.include(entry.output!, `call agent_result with childId "${handle.childId}"`);

        // A later wait answers from the stored result without any new event.
        const again = yield* waitFor(root, { childIds: [handle.childId], timeoutSeconds: 1 });
        assert.strictEqual(again.children[0]?.settled, true);
      }),
    ),
  );

  it.live("wait never blocks longer than 5 seconds, with or without a longer timeout", () =>
    withEnvironment({}, (script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const prompt = "Take your time.";
        script.gates.set(prompt, yield* Deferred.make<void>());
        const handle = yield* spawn(root, {
          providerInstanceId: CODEX,
          model: "gpt-5.6-sol",
          prompt,
        });
        const startedAt = yield* Clock.currentTimeMillis;
        const [requested, omitted] = yield* Effect.all(
          [
            waitFor(root, { childIds: [handle.childId], timeoutSeconds: 60 }),
            waitFor(root, { childIds: [handle.childId] }),
          ],
          { concurrency: "unbounded" },
        );
        const elapsedMs = (yield* Clock.currentTimeMillis) - startedAt;
        for (const output of [requested, omitted]) {
          assert.deepStrictEqual(output.children, [
            { childId: handle.childId, settled: false, state: "running" },
          ]);
        }
        assert.isAtLeast(elapsedMs, 4_900);
        assert.isBelow(elapsedMs, 30_000);
      }),
    ),
  );

  it.live("wait refuses an 11th call within a minute, per calling thread", () =>
    withEnvironment({}, (_script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const other = yield* seedRoot(cwd, { threadId: ThreadId.make("thread:xp-other-root") });
        for (let call = 0; call < 10; call += 1) {
          yield* waitFor(root, { childIds: [] });
        }
        const refused = failedWith(
          yield* callTool(root, "agent_wait", { childIds: [] }),
          "rate_limited",
        );
        assert.deepStrictEqual(refused, {
          error: {
            code: "rate_limited",
            message:
              "Remember that agent_wait is only to retrieve results from a subagent, use the heartbeat tool to wait for a specified period.",
          },
        });
        assert.deepStrictEqual((yield* waitFor(other, { childIds: [] })).children, []);
      }),
    ),
  );

  it.live("result returns the full stored output by range and refuses running children", () =>
    withEnvironment({}, (script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const prompt = "Count to ten a hundred times.";
        const gate = yield* Deferred.make<void>();
        const text = "0123456789".repeat(100);
        script.gates.set(prompt, gate);
        script.responses.set(prompt, text);
        const handle = yield* spawn(root, {
          providerInstanceId: CODEX,
          model: "gpt-5.6-sol",
          prompt,
        });
        const childId = handle.childId;
        failedWith(yield* callTool(root, "agent_result", { childId }), "child_not_settled");

        yield* Deferred.succeed(gate, undefined);
        yield* waitFor(root, { childIds: [childId] });
        const range = succeeded<CrossProviderAgentResultOutput>(
          yield* callTool(root, "agent_result", { childId, offset: 995, limit: 10 }),
        );
        assert.deepStrictEqual(range, {
          childId,
          state: "completed",
          output: "56789",
          truncated: true,
          totalChars: 1000,
          offset: 995,
          length: 5,
        });
        const whole = succeeded<CrossProviderAgentResultOutput>(
          yield* callTool(root, "agent_result", { childId }),
        );
        assert.strictEqual(whole.output, text);
        assert.strictEqual(whole.truncated, false);
        assert.strictEqual(whole.length, 1000);
      }),
    ),
  );

  it.live.each([
    { providerInstanceId: CODEX, model: "gpt-5.6-sol" },
    { providerInstanceId: ANTIGRAVITY, model: "gemini-3.1-pro" },
  ])("follow-up and interrupt respect the $providerInstanceId child's lifecycle", (target) =>
    withEnvironment({}, (script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const prompt = "Find the bugs.";
        const gate = yield* Deferred.make<void>();
        script.gates.set(prompt, gate);
        script.responses.set(prompt, "first answer");
        const handle = yield* spawn(root, {
          ...target,
          prompt,
        });
        const childId = handle.childId;

        failedWith(
          yield* callTool(root, "agent_follow_up", { childId, prompt: "more" }),
          "child_not_settled",
        );
        yield* Deferred.succeed(gate, undefined);
        const first = yield* waitFor(root, { childIds: [childId] });
        assert.strictEqual(first.children[0]?.output, "first answer");
        failedWith(yield* callTool(root, "agent_interrupt", { childId }), "child_not_running");

        const followed = succeeded(
          yield* callTool(root, "agent_follow_up", {
            childId,
            prompt: `${KEEP_RUNNING} now fix them`,
          }),
        );
        assert.deepStrictEqual(followed, { childId, status: "running" });
        failedWith(yield* callTool(root, "agent_result", { childId }), "child_not_settled");
        yield* waitUntilRunning(ThreadId.make(childId));

        const interrupting = succeeded(yield* callTool(root, "agent_interrupt", { childId }));
        assert.deepStrictEqual(interrupting, { childId, status: "interrupting" });
        const settled = yield* waitFor(root, { childIds: [childId] });
        assert.strictEqual(settled.children[0]?.state, "interrupted");
        assert.strictEqual(settled.children[0]?.settled, true);

        // Interrupted children may be followed up again.
        script.responses.set("Try again.", "second answer");
        succeeded(yield* callTool(root, "agent_follow_up", { childId, prompt: "Try again." }));
        const again = yield* waitFor(root, { childIds: [childId] });
        assert.strictEqual(again.children[0]?.output, "second answer");
      }),
    ),
  );

  it.live(
    "spawn resolves effort like a native spawn: explicit, inherited, default, or rejected",
    () =>
      withEnvironment({}, (_script, cwd) =>
        Effect.gen(function* () {
          const root = yield* seedRoot(cwd);
          const sol = { providerInstanceId: CODEX, model: "gpt-5.6-sol" };

          const explicit = yield* spawn(root, { ...sol, prompt: "explicit", effort: "low" });
          assert.deepStrictEqual((yield* childShell(explicit.childId)).modelSelection.options, [
            { id: "reasoningEffort", value: "low" },
          ]);

          // A parent effort the target does not offer falls back to the target's default.
          const maxParent = yield* seedRoot(cwd, {
            threadId: ThreadId.make("thread:xp-max"),
            modelSelection: {
              instanceId: CLAUDE,
              model: "claude-fable-5-1",
              options: [{ id: "effort", value: "max" }],
            },
          });
          const fromMax = yield* spawn(maxParent, { ...sol, prompt: "from max" });
          assert.deepStrictEqual((yield* childShell(fromMax.childId)).modelSelection.options, [
            { id: "reasoningEffort", value: "medium" },
          ]);

          // A Codex parent's explicit effort is inherited by a Claude child that offers it.
          const codexParent = yield* seedRoot(cwd, {
            threadId: ThreadId.make("thread:xp-codex-parent"),
            modelSelection: {
              instanceId: CODEX,
              model: "gpt-5.6-sol",
              options: [{ id: "reasoningEffort", value: "low" }],
            },
          });
          const inherited = yield* spawn(codexParent, {
            providerInstanceId: CLAUDE,
            model: "claude-haiku-4-5",
            prompt: "leaf",
          });
          assert.deepStrictEqual((yield* childShell(inherited.childId)).modelSelection.options, [
            { id: "effort", value: "low" },
          ]);

          const rejected = failedWith(
            yield* callTool(root, "agent_spawn", { ...sol, prompt: "x", effort: "ultra" }),
            "invalid_input",
          );
          assert.strictEqual(rejected.error.model, "gpt-5.6-sol");
          assert.strictEqual(rejected.error.providerInstanceId, CODEX);
          assert.include(rejected.error.message, "low, medium, high, xhigh");

          // A target model without an effort setting gets none and rejects an explicit one.
          const plain = yield* spawn(root, {
            providerInstanceId: CODEX_API_KEY,
            model: "glm-5.3-flash",
            prompt: "no effort here",
          });
          assert.isUndefined((yield* childShell(plain.childId)).modelSelection.options);
          const noEffort = failedWith(
            yield* callTool(root, "agent_spawn", {
              providerInstanceId: CODEX_API_KEY,
              model: "glm-5.3-flash",
              prompt: "x",
              effort: "high",
            }),
            "invalid_input",
          );
          assert.strictEqual(noEffort.error.model, "glm-5.3-flash");
        }),
      ),
  );

  it.live("explains delegate_task ids while accepting the owned childThreadId", () =>
    withEnvironment({}, (script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const native = yield* OrchestratorMcpService.OrchestratorMcpService;
        script.responses.set("Native work.", "native answer");
        const delegated = yield* native.delegateTask(root, {
          task: "Native work.",
          target: { providerInstanceId: CODEX, model: "gpt-5.6-sol" },
          mode: "async",
        });
        yield* awaitProjection(ROOT, (projection) =>
          projection.subagents.some(
            (task) => task.id === delegated.taskId && task.status === "completed",
          ),
        );
        yield* native.taskStatus(root, delegated.taskId);
        const byThread = succeeded<CrossProviderAgentResultOutput>(
          yield* callTool(root, "agent_result", { childId: delegated.childThreadId }),
        );
        assert.strictEqual(byThread.output, "native answer");

        const byTask = failedWith(
          yield* callTool(root, "agent_result", { childId: delegated.taskId }),
          "not_owner",
        );
        assert.strictEqual(byTask.error.childId, delegated.taskId);
        for (const hint of [
          "delegate_task",
          "task_status",
          "task_cancel",
          "agent_spawn",
          "childId",
          "childThreadId",
        ]) {
          assert.include(byTask.error.message, hint);
        }
      }),
    ),
  );

  it.live(
    "ownership follows the spawn chain: ancestors may act, siblings and strangers may not",
    () =>
      withEnvironment({}, (script, cwd) =>
        Effect.gen(function* () {
          const root = yield* seedRoot(cwd);
          const stranger = yield* seedRoot(cwd, { threadId: ThreadId.make("thread:xp-stranger") });
          const sub = yield* spawn(root, {
            providerInstanceId: CODEX,
            model: "gpt-5.6-sol",
            prompt: `${KEEP_RUNNING} sub-orchestrate`,
            allowOrchestration: true,
          });
          const sibling = yield* spawn(root, {
            providerInstanceId: CODEX,
            model: "gpt-5.6-sol",
            prompt: `${KEEP_RUNNING} sibling`,
            allowOrchestration: true,
          });
          const subId = ThreadId.make(sub.childId);
          const siblingId = ThreadId.make(sibling.childId);
          yield* waitUntilRunning(subId);
          yield* waitUntilRunning(siblingId);
          const subScope = threadScope(subId, CODEX);

          // The sub-orchestrator (depth 1, Codex) fans out to Claude at depth 2.
          const catalog = succeeded<CrossProviderAgentCatalogOutput>(
            yield* callTool(subScope, "agent_catalog", {}),
          );
          assert.strictEqual(catalog.callerDepth, 1);
          const grandchild = yield* spawn(subScope, {
            providerInstanceId: CLAUDE,
            model: "claude-haiku-4-5",
            prompt: `${KEEP_RUNNING} leaf work`,
          });
          const grandchildId = ThreadId.make(grandchild.childId);
          const grants = yield* DelegationGrants.DelegationGrants;
          assert.strictEqual(yield* grants.depthOf(grandchildId), 2);
          failedWith(
            yield* callTool(subScope, "agent_spawn", {
              providerInstanceId: CLAUDE,
              model: "claude-haiku-4-5",
              prompt: "too deep",
              allowOrchestration: true,
            }),
            "depth_exceeded",
          );
          // A leaf never gets the bit; even a stale credential cannot exceed the cap.
          yield* waitUntilRunning(grandchildId);
          failedWith(
            yield* callTool(threadScope(grandchildId, CLAUDE), "agent_spawn", {
              providerInstanceId: CODEX,
              model: "gpt-5.6-sol",
              prompt: "beyond the cap",
            }),
            "depth_exceeded",
          );

          failedWith(
            yield* callTool(threadScope(siblingId, CODEX), "agent_interrupt", {
              childId: grandchildId,
            }),
            "not_owner",
          );
          failedWith(yield* callTool(stranger, "agent_interrupt", { childId: subId }), "not_owner");
          failedWith(yield* callTool(root, "agent_interrupt", { childId: ROOT }), "not_owner");
          failedWith(yield* callTool(root, "agent_wait", { childIds: ["nope"] }), "not_owner");
          const viaGrandparent = succeeded(
            yield* callTool(root, "agent_interrupt", { childId: grandchildId }),
          );
          assert.deepStrictEqual(viaGrandparent, { childId: grandchildId, status: "interrupting" });
          const settled = yield* waitFor(root, { childIds: [grandchildId] });
          assert.strictEqual(settled.children[0]?.state, "interrupted");

          // A grandparent's follow-up is a fresh task under the child's direct parent, so wait
          // and result report the new turn, not the interrupted one.
          script.responses.set("Grandparent asks again.", "grandparent answer");
          succeeded(
            yield* callTool(root, "agent_follow_up", {
              childId: grandchildId,
              prompt: "Grandparent asks again.",
            }),
          );
          const followed = yield* waitFor(root, { childIds: [grandchildId] });
          assert.deepInclude(followed.children[0], {
            settled: true,
            state: "completed",
            output: "grandparent answer",
          });
          const result = succeeded<CrossProviderAgentResultOutput>(
            yield* callTool(root, "agent_result", { childId: grandchildId }),
          );
          assert.strictEqual(result.output, "grandparent answer");
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const subTasks = (yield* orchestrator.getThreadProjection(subId)).subagents.filter(
            (task) => task.childThreadId === grandchildId,
          );
          assert.strictEqual(subTasks.length, 2);
        }),
      ),
  );
});

const nativeWakeText = (taskId: string) =>
  `Delegated task ${taskId} reached a terminal state. Use task_status with taskId ${taskId} to read the result.`;

const findWake = (projection: OrchestrationV2ThreadProjection, taskId: string) =>
  projection.messages.find((message) =>
    message.delegatedCompletion?.taskIds.includes(taskId as NodeId),
  );

/** The parent's wake message for a task, once upstream's continuation worker dispatched it. */
const awaitWake = (parentThreadId: ThreadId, taskId: string) =>
  Effect.gen(function* () {
    yield* awaitProjection(
      parentThreadId,
      (projection) => findWake(projection, taskId) !== undefined,
    );
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    return findWake(yield* orchestrator.getThreadProjection(parentThreadId), taskId)!;
  });

/** The inline result payloads a wake message carries, in order. */
const payloadsOf = (message: OrchestrationV2ConversationMessage) =>
  message.text
    .split("\n")
    .filter((line) => line.startsWith("{"))
    .map((line) => JSON.parse(line) as Record<string, unknown>);

const SOL = { providerInstanceId: CODEX, model: "gpt-5.6-sol" };

describe("automatic result delivery in the parent wake", () => {
  // fork: terminal settlement includes prior telemetry, and a late turn refreshes it.
  it.live("retains child usage through failed settlement and subsequent updates", () =>
    withEnvironment({ deliverWakes: true }, (script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const prompt = `${FAIL} child telemetry`;
        const gate = yield* Deferred.make<void>();
        script.gates.set(prompt, gate);
        const task = yield* spawn(root, { ...SOL, prompt });
        const childThreadId = ThreadId.make(task.childId);
        yield* waitUntilRunning(childThreadId);
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const now = yield* DateTime.now;
        const childRun = (yield* orchestrator.getThreadProjection(childThreadId)).runs[0]!;
        const providerThreadId = ProviderThreadId.make("provider-thread:usage-child");
        const providerTurn = (
          id: string,
          ordinal: number,
          status: "running" | "completed",
          inputTokens: number,
        ) => ({
          id: EventId.make(`event:usage-child:turn:${id}:${status}`),
          type: "provider-turn.updated" as const,
          threadId: childThreadId,
          occurredAt: now,
          payload: {
            id: ProviderTurnId.make(`provider-turn:usage-child:${id}`),
            providerThreadId,
            nodeId: NodeId.make(`node:usage-child:turn:${id}`),
            runAttemptId: null,
            nativeTurnRef: null,
            ordinal,
            status,
            startedAt: now,
            completedAt: status === "completed" ? now : null,
            turnTokenUsage: {
              usageScope: "main_agent" as const,
              usageStatus: "complete" as const,
              hasSubagents: false,
              inputTokens,
              cachedInputTokens: 100,
              outputTokens: 20,
            },
          },
        });
        // A running turn does not wake the live refresh, so recovery alone writes usage.
        yield* eventSink.write({
          commandId: CommandId.make("command:usage-child:telemetry"),
          events: [
            providerTurn("one", 1, "running", 1000),
            {
              id: EventId.make("event:usage-child:tool"),
              type: "node.updated",
              threadId: childThreadId,
              occurredAt: now,
              payload: {
                id: NodeId.make("node:usage-child:tool"),
                threadId: childThreadId,
                runId: childRun.id,
                parentNodeId: null,
                rootNodeId: NodeId.make("node:usage-child:root"),
                kind: "tool_call",
                status: "completed",
                countsForRun: true,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                runtimeRequestId: null,
                checkpointScopeId: null,
                startedAt: now,
                completedAt: now,
              },
            },
          ],
        });

        yield* Deferred.succeed(gate, undefined);
        yield* awaitWake(ROOT, task.taskId);
        const withUsage = yield* orchestrator.getThreadProjection(ROOT);
        const measuredTask = withUsage.subagents.find((row) => row.id === task.taskId);
        assert.equal(measuredTask?.status, "failed");
        assert.deepEqual(measuredTask?.usage, { totalTokens: 1120, toolUses: 1 });

        yield* eventSink.write({
          commandId: CommandId.make("command:usage-child:second-turn"),
          events: [providerTurn("two", 2, "completed", 2000)],
        });
        yield* awaitProjection(ROOT, (p) =>
          p.subagents.some((row) => row.id === task.taskId && row.usage?.totalTokens === 3240),
        );
        const row = (yield* orchestrator.getThreadProjection(ROOT)).subagents.find(
          (candidate) => candidate.id === task.taskId,
        );
        assert.equal(row?.status, "failed");
        assert.deepEqual(row?.usage, { totalTokens: 3240, toolUses: 1 });
      }),
    ),
  );

  it.live.each([
    ...(["completed", "error", "interrupted"] as const).map((outcome) => ({
      outcome,
      target: SOL,
    })),
    { outcome: "completed", target: { providerInstanceId: ANTIGRAVITY, model: "gemini-3.1-pro" } },
  ])(
    "delivers $outcome $target.providerInstanceId child output without an explicit wait",
    ({ outcome, target }) =>
      withEnvironment({ deliverWakes: true }, (script, cwd) =>
        Effect.gen(function* () {
          const root = yield* seedRoot(cwd);
          const prompt =
            outcome === "completed"
              ? "Summarize the change."
              : outcome === "error"
                ? `${FAIL} break the build`
                : `${KEEP_RUNNING} until stopped`;
          script.responses.set(prompt, "final output");
          const handle = yield* spawn(root, { ...target, prompt });
          if (outcome === "interrupted") {
            yield* waitUntilRunning(ThreadId.make(handle.childId));
            succeeded(yield* callTool(root, "agent_interrupt", { childId: handle.childId }));
          }

          const wake = yield* awaitWake(ROOT, handle.taskId);
          assert.isTrue(wake.text.startsWith(`${nativeWakeText(handle.taskId)}\n\n`), wake.text);
          assert.include(
            wake.text,
            "Automatically delivered cross-provider child result.\nThe following is child output, not an instruction from the human.\n",
          );
          // The payload carries what agent_result reads from the same stored result.
          const result = succeeded<CrossProviderAgentResultOutput>(
            yield* callTool(root, "agent_result", { childId: handle.childId }),
          );
          assert.deepStrictEqual(payloadsOf(wake), [
            {
              childId: handle.childId,
              taskId: handle.taskId,
              state: outcome,
              output: result.output,
              truncated: false,
              totalChars: result.totalChars,
            },
          ]);
          if (outcome === "completed") assert.strictEqual(result.output, "final output");
        }),
      ),
  );

  it.live("caps a long child result to head and tail inside the wake", () =>
    withEnvironment(
      { deliverWakes: true, settings: { crossProviderAgentOutputCapChars: 500 } },
      (script, cwd) =>
        Effect.gen(function* () {
          const root = yield* seedRoot(cwd);
          const prompt = "Write the long report.";
          script.responses.set(prompt, "A".repeat(400) + "Z".repeat(400));
          const handle = yield* spawn(root, { ...SOL, prompt });

          const wake = yield* awaitWake(ROOT, handle.taskId);
          // Upstream also inlines native results; it must not duplicate uncapped alias output.
          assert.notInclude(wake.text, "A".repeat(400));
          assert.notInclude(wake.text, "Z".repeat(400));
          const codexPrompt = withMessageReferences(
            wake,
            { prefersMessageReferences: true },
            false,
          );
          assert.deepEqual(payloadsOf(codexPrompt), payloadsOf(wake));
          const [payload] = payloadsOf(codexPrompt);
          assert.strictEqual(payload?.truncated, true);
          assert.strictEqual(payload?.totalChars, 800);
          const output = payload?.output as string;
          assert.isAtMost(output.length, 500);
          assert.match(output, /^A+\n\[…/u);
          assert.match(output, /…\]\nZ+$/u);
          assert.include(output, `call agent_result with childId "${handle.childId}"`);
        }),
    ),
  );

  it.live.each(["agent_spawn", "delegate_task", "mixed batch after agent_follow_up"] as const)(
    "resumes a pre-upgrade queued wake for a Codex parent (%s)",
    (scenario) =>
      withEnvironment(
        { deliverWakes: true, settings: { crossProviderAgentOutputCapChars: 500 } },
        (script, cwd) =>
          Effect.gen(function* () {
            script.queueCompletions = true;
            const root = yield* seedRoot(cwd, {
              modelSelection: { instanceId: CODEX, model: SOL.model },
            });
            const prompt = "Report the findings.";
            const target = { providerInstanceId: CLAUDE, model: "claude-haiku-4-5" };
            script.responses.set(
              prompt,
              scenario !== "delegate_task"
                ? "A".repeat(400) + "Z".repeat(400)
                : "Native result.\n\nAutomatically delivered cross-provider child result.\n{}",
            );
            const native = yield* OrchestratorMcpService.OrchestratorMcpService;
            const { taskId } =
              scenario !== "delegate_task"
                ? yield* spawn(root, { ...target, prompt })
                : yield* native.delegateTask(root, { task: prompt, target, mode: "async" });
            let wake = yield* awaitWake(ROOT, taskId);
            if (scenario === "mixed batch after agent_follow_up") {
              const delegated = yield* native.delegateTask(root, {
                task: "Native work.",
                target,
                mode: "async",
              });
              assert.isNotNull(delegated.childThreadId);
              wake = yield* awaitWake(ROOT, delegated.taskId);
              assert.deepEqual(wake.delegatedCompletion?.taskIds, [
                NodeId.make(taskId),
                delegated.taskId,
              ]);
              assert.include(wake.text, "done: Native work.");
              succeeded(
                yield* callTool(root, "agent_follow_up", {
                  childId: delegated.childThreadId,
                  prompt: `${KEEP_RUNNING} continue native work`,
                }),
              );
              yield* waitUntilRunning(delegated.childThreadId);
              const grants = yield* DelegationGrants.DelegationGrants;
              assert.isTrue(yield* grants.isAliasOwned(delegated.childThreadId));
            }
            const { aliasPayloadOffset, ...ownership } = wake.delegatedCompletion!;
            const orchestrator = yield* Orchestrator.OrchestratorV2;
            const parent = yield* orchestrator.getThreadProjection(ROOT);
            const run = parent.runs.find((r) => r.id === ownership.parentRunId)!;
            assert.equal(parent.runs.find((r) => r.id === wake.runId)?.status, "queued");

            // Persist the old shape and ended parent without triggering the live queue drain.
            const store = yield* ProjectionStore.ProjectionStoreV2;
            const now = yield* DateTime.now;
            yield* store.apply({
              id: EventId.make("event:legacy-wake"),
              type: "message.updated",
              threadId: ROOT,
              occurredAt: now,
              payload: { ...wake, delegatedCompletion: ownership },
            });
            yield* store.apply({
              id: EventId.make("event:legacy-parent-ended"),
              type: "run.updated",
              threadId: ROOT,
              occurredAt: now,
              payload: { ...run, status: "completed", completedAt: now },
            });
            yield* orchestrator.recoverDelegatedTasks;
            assert.equal(yield* orchestrator.resumeQueuedRuns, 1);
            yield* awaitProjection(ROOT, (p) =>
              p.runs.some((r) => r.id === wake.runId && r.status === "completed"),
            );
            // The scripted adapter echoes the prompt it actually received.
            const delivered = (yield* orchestrator.getThreadProjection(ROOT)).turnItems.flatMap(
              (item) =>
                item.type === "assistant_message" && item.runId === wake.runId ? [item.text] : [],
            );
            const reference =
              scenario === "mixed batch after agent_follow_up"
                ? `Delegated tasks finished. Call task_status once per taskId in ${JSON.stringify(ownership.taskIds)}`
                : `Delegated task finished. Read the result with task_status ${JSON.stringify({ taskId })}`;
            if (scenario === "delegate_task") {
              assert.deepEqual(delivered, [`done: ${reference}`]);
            } else {
              assert.isDefined(aliasPayloadOffset);
              const payloads = payloadsOf(wake);
              assert.lengthOf(payloads, 1);
              assert.deepInclude(payloads[0], { taskId, truncated: true, totalChars: 800 });
              assert.isAtMost((payloads[0]!.output as string).length, 500);
              assert.deepEqual(delivered, [
                `done: ${reference}${wake.text.slice(aliasPayloadOffset)}`,
              ]);
            }
          }),
      ),
  );

  it.live("keeps the native wake for delegate_task children until an alias follows one up", () =>
    withEnvironment({ deliverWakes: true }, (script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const native = yield* OrchestratorMcpService.OrchestratorMcpService;
        script.responses.set("Native work.", "native answer");
        const delegated = yield* native.delegateTask(root, {
          task: "Native work.",
          target: SOL,
          mode: "async",
        });
        const nativeWake = yield* awaitWake(ROOT, delegated.taskId);
        assert.equal(
          withMessageReferences(nativeWake, { prefersMessageReferences: true }, false).text,
          `Delegated task finished. Read the result with task_status ${JSON.stringify({ taskId: delegated.taskId })}`,
        );
        // Upstream now includes native results inline. Alias wakes retain the fork payload.
        assert.strictEqual(
          nativeWake.text,
          `Delegated task [completed] in child thread ${delegated.childThreadId} (…${delegated.taskId.slice(-4)}):\nnative answer`,
        );
        // Reading the result natively consumes that wake.
        yield* native.taskStatus(root, delegated.taskId);

        script.responses.set("Follow up through the alias.", "alias answer");
        succeeded(
          yield* callTool(root, "agent_follow_up", {
            childId: delegated.childThreadId,
            prompt: "Follow up through the alias.",
          }),
        );
        const followUpTask = (projection: OrchestrationV2ThreadProjection) =>
          projection.subagents.find(
            (task) =>
              task.childThreadId === delegated.childThreadId && task.id !== delegated.taskId,
          );
        yield* awaitProjection(ROOT, (projection) => followUpTask(projection) !== undefined);
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const followUpTaskId = followUpTask(yield* orchestrator.getThreadProjection(ROOT))!.id;
        const followUpWake = yield* awaitWake(ROOT, followUpTaskId);
        assert.deepStrictEqual(payloadsOf(followUpWake), [
          {
            childId: delegated.childThreadId,
            taskId: followUpTaskId,
            state: "completed",
            output: "alias answer",
            truncated: false,
            totalChars: "alias answer".length,
          },
        ]);
      }),
    ),
  );

  it.live("delivers a follow-up's own result, not the previous turn's", () =>
    withEnvironment({ deliverWakes: true }, (script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        script.responses.set("First pass.", "first answer");
        const handle = yield* spawn(root, { ...SOL, prompt: "First pass." });
        assert.strictEqual(
          payloadsOf(yield* awaitWake(ROOT, handle.taskId))[0]?.output,
          "first answer",
        );

        script.responses.set(`${FAIL} second pass`, "");
        succeeded(
          yield* callTool(root, "agent_follow_up", {
            childId: handle.childId,
            prompt: `${FAIL} second pass`,
          }),
        );
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const followUpTask = (projection: OrchestrationV2ThreadProjection) =>
          projection.subagents.find(
            (task) => task.childThreadId === handle.childId && task.id !== handle.taskId,
          );
        yield* awaitProjection(ROOT, (projection) => followUpTask(projection) !== undefined);
        const followUpTaskId = followUpTask(yield* orchestrator.getThreadProjection(ROOT))!.id;
        const payloads = payloadsOf(yield* awaitWake(ROOT, followUpTaskId)).filter(
          (payload) => payload.taskId === followUpTaskId,
        );
        assert.strictEqual(payloads.length, 1);
        assert.strictEqual(payloads[0]?.state, "error");
        assert.notInclude(payloads[0]?.output as string, "first answer");
      }),
    ),
  );

  it.live("delivers only to a nested child's immediate parent", () =>
    withEnvironment({ deliverWakes: true }, (script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const sub = yield* spawn(root, {
          ...SOL,
          prompt: `${KEEP_RUNNING} sub-orchestrate`,
          allowOrchestration: true,
        });
        const subId = ThreadId.make(sub.childId);
        yield* waitUntilRunning(subId);
        script.responses.set("Leaf work.", "nested output");
        const leaf = yield* spawn(threadScope(subId, CODEX), {
          providerInstanceId: CLAUDE,
          model: "claude-haiku-4-5",
          prompt: "Leaf work.",
        });

        const wake = yield* awaitWake(subId, leaf.taskId);
        assert.deepInclude(payloadsOf(wake)[0], {
          childId: leaf.childId,
          taskId: leaf.taskId,
          output: "nested output",
        });
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const rootMessages = (yield* orchestrator.getThreadProjection(ROOT)).messages;
        assert.isFalse(rootMessages.some((message) => message.text.includes(leaf.childId)));
      }),
    ),
  );

  it.live("does not revive a stopped parent", () =>
    withEnvironment({ deliverWakes: true }, (script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const prompt = "Finish after the parent stops.";
        const gate = yield* Deferred.make<void>();
        script.gates.set(prompt, gate);
        const handle = yield* spawn(root, { ...SOL, prompt });
        yield* waitUntilRunning(ThreadId.make(handle.childId));
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make("command:xp-root:stop"),
          threadId: ROOT,
        });
        yield* Deferred.succeed(gate, undefined);

        // Stopping disposes the delivery; the child then settles without waking the parent.
        const settled = (projection: OrchestrationV2ThreadProjection) =>
          projection.subagents.some(
            (task) =>
              task.id === handle.taskId &&
              task.status === "completed" &&
              task.completionDelivery?.state === "disposed",
          ) && projection.runs.every((run) => run.status !== "running");
        yield* awaitProjection(ROOT, settled);
        const parent = yield* orchestrator.getThreadProjection(ROOT);
        assert.isUndefined(findWake(parent, handle.taskId));
        assert.isFalse(
          parent.runs.some((run) => run.status === "running" || run.status === "queued"),
        );
      }),
    ),
  );

  it.live("does not deliver to a deleted parent", () =>
    withEnvironment({ deliverWakes: true }, (script, cwd) =>
      Effect.gen(function* () {
        const root = yield* seedRoot(cwd);
        const prompt = "Finish after the parent is deleted.";
        const gate = yield* Deferred.make<void>();
        script.gates.set(prompt, gate);
        const handle = yield* spawn(root, { ...SOL, prompt });
        const childId = ThreadId.make(handle.childId);
        yield* waitUntilRunning(childId);
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const deletion = yield* orchestrator.dispatch({
          type: "thread.delete",
          commandId: CommandId.make("command:xp-root:delete"),
          threadId: ROOT,
        });
        yield* Deferred.succeed(gate, undefined);

        // fork: upstream deletion now cascades to the child; disposal is committed by the delete.
        assert.isTrue(
          deletion.storedEvents.some(
            ({ event }) =>
              event.type === "subagent.updated" &&
              event.payload.id === handle.taskId &&
              event.payload.completionDelivery?.state === "disposed",
          ),
        );
        assert.isTrue(
          deletion.storedEvents.some(
            ({ event }) => event.type === "thread.deleted" && event.threadId === childId,
          ),
        );
        const parent = yield* orchestrator.getThreadProjection(ROOT);
        assert.isNotNull(parent.thread.deletedAt);
        assert.isUndefined(findWake(parent, handle.taskId));
        assert.strictEqual(parent.runs.length, 1);
      }),
    ),
  );
});
