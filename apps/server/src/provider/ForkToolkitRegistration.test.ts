import * as ThreadViewers from "../orchestration-v2/ThreadViewers.ts"; // fork
import * as HandoffTestkit from "../peer/handoff/ThreadHandoff.testkit.ts"; // fork
import { ThreadImportService } from "../orchestration-v2/ThreadImportService.ts"; // fork
import { WorkspaceFolders } from "../workspace/WorkspaceFolders.ts"; // fork
import { McpSignIn } from "../mcpApps/McpSignIn.ts"; // fork
import { HostResources } from "../resourceTelemetry/HostResources.ts"; // fork
// fork: registration uses upstream's workflow, feedback and tool-visibility services.
import { Workflows } from "../workflows/Workflows.ts";
import { TaskFolders } from "../workspace/TaskFolders.ts";
import { FeedbackStore } from "../feedback/FeedbackStore.ts";
import { AnalyticsService } from "../telemetry/AnalyticsService.ts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { ThreadIssueService } from "../orchestration-v2/ThreadIssueService.ts";
import { PullRequestService } from "../pullRequest/PullRequestService.ts";
import { IssueService } from "../issue/IssueService.ts";
import { GitManager } from "../git/GitManager.ts";
import { EnvironmentThemeService } from "../environmentTheme.ts";
import { HeartbeatService } from "../heartbeat/HeartbeatService.ts";
import { DelegationGrants } from "../orchestration-v2/fork/DelegationGrants.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { AssetSigner } from "../assets/AssetSigner.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { McpProviderSessions } from "@t3tools/provider-core/server/McpProviderSessions";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { McpServer } from "effect/ai";

import { ServerSecretStore } from "../auth/ServerSecretStore.ts";
import { ServerConfig } from "../config.ts";
import { DeviceService } from "../device/DeviceService.ts";
import { ServerEnvironment } from "../environment/ServerEnvironment.ts";
import { GitWorkflowService } from "../git/GitWorkflowService.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import { PreviewAutomationBroker } from "../mcp/PreviewAutomationBroker.ts";
import { OrchestratorV2 } from "../orchestration-v2/Orchestrator.ts";
import { ProviderAdapterRegistryV2 } from "../orchestration-v2/ProviderAdapterRegistry.ts";
import { ThreadLaunchService } from "../orchestration-v2/ThreadLaunchService.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import { ThreadSearch } from "../orchestration-v2/ThreadSearch.ts";
import { PeerForwarding } from "../peer/PeerForwarding.ts";
import { PeerLinkRequests } from "../peer/PeerLinkRequests.ts";
import { PeerLinks } from "../peer/PeerLinks.ts";
import { RemoteDelegation } from "../peer/RemoteDelegation.ts";
import { PreviewManager } from "../preview/Manager.ts";
import { PreviewBrowser } from "../preview/PreviewBrowser.ts";
import { ManagedProjectFolders } from "../project/ManagedProjectFolders.ts";
import { ProjectCloneTracker } from "../project/ProjectCloneTracker.ts";
import { ProjectService } from "../project/ProjectService.ts";
import { ProjectSetupScriptRunner } from "../project/ProjectSetupScriptRunner.ts";
import { PullRequestReviewGuideService } from "../pullRequest/PullRequestReviewGuideService.ts";
import { ScheduledTaskService } from "../scheduledTasks/ScheduledTaskService.ts";
import { SecretRequests } from "../secrets/SecretRequests.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { SourceControlRepositoryService } from "../sourceControl/SourceControlRepositoryService.ts";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { VcsStatusBroadcaster } from "../vcs/VcsStatusBroadcaster.ts";
import { DocumentText } from "./DocumentText.ts";
import { ProviderRegistry } from "./ProviderRegistry.ts";

// Registration only stores tool definitions, so the handlers' services are never called.
const toolHandlerServices = Layer.mergeAll(
  ThreadViewers.layer,
  HandoffTestkit.layerUnused,
  Layer.mock(ThreadImportService)({}),
  Layer.mock(WorkspaceFolders)({}),
  Layer.mock(McpSignIn)({}),
  Layer.mock(HostResources)({}),
  Layer.mock(Workflows)({}),
  Layer.mock(TaskFolders)({}),
  Layer.mock(FeedbackStore)({}),
  Layer.mock(AnalyticsService)({}),
  NodeSqliteClient.layer({ filename: ":memory:" }),
  Layer.mock(ThreadIssueService)({}),
  Layer.mock(PullRequestService)({}),
  Layer.mock(IssueService)({}),
  Layer.mock(GitManager)({}),
  Layer.mock(EnvironmentThemeService)({}),
  Layer.mock(AssetSigner)({}),
  Layer.mock(DeviceService)({}),
  Layer.mock(DocumentText)({}),
  Layer.mock(GitVcsDriver)({}),
  Layer.mock(GitWorkflowService)({}),
  Layer.mock(ManagedProjectFolders)({ namedProjectsRoot: "" }),
  Layer.mock(McpProviderSessions)({}),
  Layer.mock(OrchestratorV2)({}),
  Layer.mock(PeerForwarding)({}),
  Layer.mock(PeerLinkRequests)({}),
  Layer.mock(PeerLinks)({}),
  Layer.mock(PreviewAutomationBroker)({}),
  Layer.mock(PreviewBrowser)({}),
  Layer.mock(PreviewManager)({}),
  Layer.mock(ProjectCloneTracker)({}),
  Layer.mock(ProjectService)({}),
  Layer.mock(ProjectSetupScriptRunner)({}),
  Layer.mock(ProviderAdapterRegistryV2)({}),
  Layer.mock(ProviderRegistry)({}),
  Layer.mock(PullRequestReviewGuideService)({}),
  Layer.mock(RemoteDelegation)({}),
  Layer.mock(HeartbeatService)({}),
  Layer.mock(DelegationGrants)({}),
  Layer.mock(ScheduledTaskService)({}),
  Layer.mock(SecretRequests)({}),
  ServerConfig.layerTest(process.cwd(), { prefix: "t3-agent-context-budget-" }),
  Layer.mock(ServerEnvironment)({}),
  Layer.mock(ServerSecretStore)({}),
  Layer.mock(ServerSettingsService)({}),
  Layer.mock(SourceControlRepositoryService)({}),
  Layer.mock(ThreadLaunchService)({}),
  Layer.mock(ThreadManagementService)({}),
  Layer.mock(ThreadSearch)({}),
  Layer.mock(VcsStatusBroadcaster)({}),
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

// fork: production registration coverage moved from the deleted worktree suite.
it.effect("registers the fork tools alongside native delegation", () =>
  Effect.gen(function* () {
    const mcp = yield* McpServer.McpServer;
    expect(mcp.tools.map(({ tool }) => tool.name)).toEqual(
      expect.arrayContaining([
        "delegate_task",
        "preview_status",
        "agent_catalog",
        "agent_spawn",
        "agent_wait",
        "agent_result",
        "agent_follow_up",
        "agent_interrupt",
        "t3_heartbeat_create",
        "t3_heartbeat_list",
        "t3_heartbeat_delete",
        "t3_heartbeat_wakeup",
      ]),
    );
  }).pipe(
    Effect.provide(
      McpHttpServer.layerTools.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(toolHandlerServices),
      ),
    ),
  ),
);
