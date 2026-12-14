import { assert, describe, it } from "@effect/vitest";
import { ProviderInstanceId, RuntimeRequestId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import { Provider, Story, Thread } from "../Story.ts";

describe("Spec: Steering & Completion Races", () => {
  const story = Story.make({ name: "steering-completion" });

  it.effect(
    "promotes a steering message to the next run when completion wins during delivery",
    () => {
      const t1 = Thread.ref("steer-race-delivery");
      return story(
        Story.runningTurn(t1, "first"),

        // User steers while turn 1 is running; steerTurn suspends at the provider boundary.
        Story.when(Thread.steer(t1, "follow-up")),
        Story.call(Provider.steerTurn, { threadId: t1, text: "follow-up" }),

        // Before steerTurn responds, turn 1 finishes and the provider rejects the late steer.
        Story.emit(Provider.turnCompleted(t1)),
        Story.fail(Provider.steerTurn, Provider.steerError("turn already completed")),

        // Server automatically starts a fresh run for the steering message.
        Story.turnStarts(t1, "follow-up"),
        Story.runs(t1, ["completed", "running"]),
      );
    },
  );

  it.effect(
    "queues a steering message until turn completion when the provider declines steering",
    () => {
      const t1 = Thread.ref("steer-declined");
      return story(
        Story.runningTurn(t1, "first"),

        Story.when(Thread.steer(t1, "second")),
        Story.call(Provider.steerTurn, { threadId: t1, text: "second" }),
        Story.fail(Provider.steerTurn, Provider.steerDeclined()),

        // Still on turn 1 while running, with the declined steer queued behind it.
        Story.runs(t1, ["running", "queued"]),

        // Once turn 1 finishes, the queued steer starts automatically.
        Story.emit(Provider.turnCompleted(t1)),
        Story.turnStarts(t1, "second"),
        Story.runs(t1, ["completed", "running"]),
      );
    },
  );

  it.effect(
    "queues a steering message when the provider supports neither native steering nor interrupt-restart",
    () => {
      const noSteerStory = Story.make({
        name: "no-native-steer",
        providers: {
          codex: {
            driver: "codex",
            capabilities: {
              turns: {
                supportsActiveSteering: false,
                supportsSteeringByInterruptRestart: false,
              },
            },
          },
        },
      });
      const t1 = Thread.ref("no-steer");
      return noSteerStory(
        Story.runningTurn(t1, "first"),

        // No steerTurn or interruptTurn call is made; the message queues directly behind the active turn.
        Story.when(Thread.steer(t1, "queued-instead")),
        Story.runs(t1, ["running", "queued"]),

        Story.emit(Provider.turnCompleted(t1)),
        Story.turnStarts(t1, "queued-instead"),
        Story.runs(t1, ["completed", "running"]),
      );
    },
  );

  it.effect(
    "restarts the active turn when native steering is unsupported but interrupt-restart is",
    () => {
      const restartStory = Story.make({
        name: "steer-interrupt-restart",
        providers: {
          codex: {
            driver: "codex",
            capabilities: {
              turns: {
                supportsActiveSteering: false,
                supportsSteeringByInterruptRestart: true,
              },
            },
          },
        },
      });
      const t1 = Thread.ref("steer-restart");
      return restartStory(
        Story.runningTurn(t1, "first"),

        Story.when(Thread.steer(t1, "redirect")),
        Story.turnInterrupts(t1),
        Story.turnStarts(t1, "redirect"),
        Story.runs(t1, ["running"]),
      );
    },
  );

  // fork: Question deferral applies to external restarts, preserving explicit owner controls.
  it.effect.each([
    "owner restart",
    "owner stop",
    "owner goal",
    "external restart without question",
  ] as const)("still interrupts Claude for %s", (scenario) => {
    const claudeStory = Story.make({
      name: "claude-question-owner-controls",
      defaultModel: { instanceId: ProviderInstanceId.make("claudeAgent"), model: "test" },
      providers: {
        claudeAgent: {
          driver: "claudeAgent",
          capabilities: {
            turns: {
              supportsInterrupt: true,
              supportsQueuedMessages: true,
              supportsSteeringByInterruptRestart: false,
            },
          },
        },
      },
    });
    const t1 = Thread.ref("claude-restart-controls");
    return claudeStory(
      Story.runningTurn(t1, "first"),
      ...(scenario === "external restart without question"
        ? []
        : [Story.emit(Provider.userInputRequest(t1, { id: "question:owner-controls" }))]),
      Story.when(
        scenario === "owner stop"
          ? Thread.stop(t1)
          : scenario === "owner goal"
            ? Thread.steer(t1, "/goal ship it")
            : Thread.restart(
                t1,
                "second",
                scenario === "external restart without question"
                  ? { createdBy: "agent", creationSource: "mcp" }
                  : {},
              ),
      ),
      Story.turnInterrupts(t1),
      ...(scenario === "owner stop"
        ? [Story.runs(t1, ["interrupted"])]
        : [
            Story.turnStarts(t1, scenario === "owner goal" ? /goal ship it/ : /second/),
            Story.runs(t1, ["interrupted", "running"]),
          ]),
    );
  });

  // fork: The review reproduction must queue native goals before they create any stop intent.
  it.effect("queues an external Claude goal steer behind its live question", () => {
    const claudeStory = Story.make({
      name: "claude-external-goal-question",
      defaultModel: { instanceId: ProviderInstanceId.make("claudeAgent"), model: "test" },
      providers: {
        claudeAgent: {
          driver: "claudeAgent",
          capabilities: {
            turns: {
              supportsInterrupt: true,
              supportsQueuedMessages: true,
              supportsSteeringByInterruptRestart: false,
            },
          },
        },
      },
    });
    const t1 = Thread.ref("claude-external-goal");
    return claudeStory(
      Story.runningTurn(t1, "first"),
      Story.emit(Provider.userInputRequest(t1, { id: "question:goal" })),
      Story.when(Thread.steer(t1, "/goal ship it", { createdBy: "agent", creationSource: "mcp" })),
      Story.runs(t1, ["running", "queued"]),
      Story.projection(t1, (p) => {
        assert.isFalse(p.turnItems.some((item) => item.type === "run_interrupt_request"));
        assert.equal(p.runtimeRequests[0]?.status, "pending");
      }),
      Story.when(Thread.respond(t1, "question:goal", { answers: { target: "Staging" } })),
      Story.call(Provider.respondToRuntimeRequest, { threadId: t1 }),
      Story.succeed(Provider.respondToRuntimeRequest),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, /goal ship it/),
      Story.emit(Provider.turnCompleted(t1)),
      Story.runs(t1, ["completed", "completed"]),
    );
  });

  it.effect("drains queued messages in FIFO order after each turn completes", () => {
    const t1 = Thread.ref("fifo-queue");
    return story(
      Story.runningTurn(t1, "first"),
      Story.when(Thread.queue(t1, "second")),
      Story.when(Thread.queue(t1, "third")),
      Story.runs(t1, ["running", "queued", "queued"]),

      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "second"),
      Story.runs(t1, ["completed", "running", "queued"]),

      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "third"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.runs(t1, ["completed", "completed", "completed"]),
      Story.projection(t1, (p) => {
        assert.deepEqual(
          p.messages.filter((m) => m.role === "user").map((m) => m.text),
          ["first", "second", "third"],
        );
      }),
    );
  });

  it.effect("starts a selected held message once and preserves the remaining queue order", () => {
    const t1 = Thread.ref("start-selected-held");
    return story(
      Story.runningTurn(t1, "first"),
      Story.when(Thread.queue(t1, "second")),
      Story.when(Thread.queue(t1, "third")),
      Story.when(Thread.stop(t1)),
      Story.turnInterrupts(t1),
      Story.runs(t1, ["interrupted", "queued:held", "queued:held"]),

      // Explicitly start the second held message ("third"); starting it releases the hold so "second" runs next.
      Story.when(Thread.startQueued(t1, 1)),
      Story.turnStarts(t1, "third"),
      Story.emit(Provider.turnCompleted(t1)),

      Story.turnStarts(t1, "second"),
      Story.runs(t1, ["interrupted", "completed", "running"]),
    );
  });

  it.effect("keeps a start_immediately send queued when it races an already-running turn", () => {
    const t1 = Thread.ref("send-races-running");
    return story(
      Story.runningTurn(t1, "first"),
      Story.when(Thread.send(t1, "raced-second")),
      Story.runs(t1, ["running", "queued"]),

      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "raced-second"),
      Story.runs(t1, ["completed", "running"]),
    );
  });

  it.effect(
    "moves a promoted message that needs its own turn to the front instead of steering",
    () => {
      const ownTurnStory = Story.make({
        name: "needs-own-turn",
        providers: {
          codex: {
            driver: "codex",
            needsOwnTurn: ({ text }) => Effect.succeed(text.startsWith("/review")),
          },
        },
      });
      const t1 = Thread.ref("promote-own-turn");
      return ownTurnStory(
        Story.runningTurn(t1, "first"),
        Story.when(Thread.queue(t1, "ordinary")),
        Story.when(Thread.queue(t1, "/review changes")),
        Story.runs(t1, ["running", "queued", "queued"]),

        // Promoting "/review changes" does NOT call steerTurn; it jumps ahead of "ordinary".
        Story.when(Thread.promoteQueued(t1, 1)),
        Story.runs(t1, ["running", "queued", "queued"]),

        Story.emit(Provider.turnCompleted(t1)),
        Story.turnStarts(t1, "/review changes"),
        Story.emit(Provider.turnCompleted(t1)),

        Story.turnStarts(t1, "ordinary"),
        Story.runs(t1, ["completed", "completed", "running"]),
      );
    },
  );

  it.effect(
    "delivers approval decline with feedback to the provider and rejects responses to expired requests",
    () => {
      const t1 = Thread.ref("runtime-request-respond");
      return story(
        Story.runningTurn(t1, "run command"),
        Story.emit(Provider.approvalRequest(t1, { id: "req-decline", supportsFeedback: true })),
        Story.when(
          Thread.respond(t1, "req-decline", {
            decision: "decline",
            feedback: "Use an explicit path.",
          }),
        ),
        Story.call(Provider.respondToRuntimeRequest, {
          threadId: t1,
          requestId: RuntimeRequestId.make("req-decline"),
          decision: "decline",
          feedback: "Use an explicit path.",
        }),
        Story.succeed(Provider.respondToRuntimeRequest),

        // A pending live request expires when its session stream ends; responding afterwards is rejected.
        Story.emit(Provider.approvalRequest(t1, { id: "req-expired", supportsFeedback: true })),
        Story.emit(Provider.streamEnded(t1)),
        Story.call(Provider.interruptTurn, { threadId: t1 }),
        Story.succeed(Provider.interruptTurn),
        Story.when(
          Thread.respond(t1, "req-expired", {
            decision: "decline",
            feedback: "Too late.",
          }),
        ),
        Story.rejected("OrchestratorDispatchError", /is expired/),
      );
    },
  );
});
