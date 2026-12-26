import { describe, it, expect, vi } from "vitest";
import { Observable, of } from "rxjs";
import { AbstractAgent } from "../agent";
import { AgentSubscriber } from "../subscriber";
import { BaseEvent, EventType, RunAgentInput } from "@ag-ui/core";

class SnapshotAgent extends AbstractAgent {
  run(input: RunAgentInput): Observable<BaseEvent> {
    return of(
      { type: EventType.RUN_STARTED, threadId: input.threadId, runId: input.runId } as BaseEvent,
      { type: EventType.STATE_SNAPSHOT, snapshot: { value: input.runId } } as BaseEvent,
      {
        type: EventType.RUN_FINISHED,
        threadId: input.threadId,
        runId: input.runId,
        outcome: { type: "success" },
      } as BaseEvent,
    );
  }
  protected connect(input: RunAgentInput): Observable<BaseEvent> {
    return this.run(input);
  }
}

function deferred<T = void>() {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

const methods = ["runAgent", "connectAgent"] as const;

describe("async onRunFinalized", () => {
  it.each(methods)(
    "%s does not resolve until the finalizer has settled and applied its mutation",
    async (method) => {
      const agent = new SnapshotAgent({ threadId: "t" });
      const release = deferred();
      const entered = deferred();
      const subscriber: AgentSubscriber = {
        async onRunFinalized() {
          entered.resolve();
          await release.promise;
          return { state: { value: "finalized" } };
        },
      };

      let settled = false;
      const run = agent[method]({ runId: "first" }, subscriber).then((r) => {
        settled = true;
        return r;
      });
      await entered.promise;
      // Give the run every chance to resolve early.
      for (let i = 0; i < 20; i++) await Promise.resolve();
      await new Promise((r) => setTimeout(r, 5));
      expect(settled).toBe(false);

      release.resolve();
      await run;
      expect(agent.state).toEqual({ value: "finalized" });
    },
  );

  it.each(methods)(
    "a finalizer from a finished run cannot overwrite state written by the next run (%s)",
    async (method) => {
      const agent = new SnapshotAgent({ threadId: "t" });
      const release = deferred();
      const entered = deferred();
      const first = agent[method](
        { runId: "first" },
        {
          async onRunFinalized() {
            entered.resolve();
            await release.promise;
            return { state: { value: "first-finalized" } };
          },
        },
      );
      await entered.promise;
      // A sequential caller only moves on once the run has resolved. Wait for
      // that, or for a grace period if the run is (correctly) still held open.
      const resolvedEarly = await Promise.race([
        first.then(() => true),
        new Promise<boolean>((r) => setTimeout(() => r(false), 20)),
      ]);
      expect(resolvedEarly).toBe(false);
      release.resolve();
      await first;

      await agent.runAgent({ runId: "second" });
      expect(agent.state).toEqual({ value: "second" });
      await new Promise((r) => setTimeout(r, 5));
      expect(agent.state).toEqual({ value: "second" });
    },
  );

  it("detachActiveRun waits for the finalizer", async () => {
    let opened = false;
    class Hanging extends AbstractAgent {
      run(): Observable<BaseEvent> {
        return new Observable<BaseEvent>((s) => {
          opened = true;
          s.next({ type: EventType.RUN_STARTED, threadId: "t", runId: "r" } as BaseEvent);
        });
      }
    }
    const agent = new Hanging({ threadId: "t" });
    const release = deferred();
    const entered = deferred();
    const finished = vi.fn();
    const run = agent.runAgent(
      { runId: "r" },
      {
        async onRunFinalized() {
          entered.resolve();
          await release.promise;
          finished();
        },
      },
    );
    await vi.waitFor(() => expect(opened).toBe(true));
    const detached = agent.detachActiveRun().then(() => finished.mock.calls.length);
    await entered.promise;
    await new Promise((r) => setTimeout(r, 5));
    release.resolve();
    expect(await detached).toBe(1);
    await run;
    expect(finished).toHaveBeenCalledTimes(1);
  });

  it.each(methods)(
    "%s survives a throwing finalizer without an unhandled rejection",
    async (method) => {
      const agent = new SnapshotAgent({ threadId: "t" });
      const unhandled = vi.fn();
      process.on("unhandledRejection", unhandled);
      try {
        // Subscriber errors are contained by runSubscribersWithMutation.
        await agent[method](
          { runId: "r" },
          {
            async onRunFinalized() {
              throw new Error("finalizer boom");
            },
          },
        );
        await new Promise((r) => setTimeout(r, 5));
        expect(unhandled).not.toHaveBeenCalled();
        // The agent stays usable.
        await agent.runAgent({ runId: "next" });
        expect(agent.state).toEqual({ value: "next" });
      } finally {
        process.off("unhandledRejection", unhandled);
      }
    },
  );

  it("keeps the run's own error when both the run and the finalizer fail", async () => {
    class Failing extends AbstractAgent {
      run(): Observable<BaseEvent> {
        return new Observable<BaseEvent>((s) => s.error(new Error("run boom")));
      }
    }
    const agent = new Failing({ threadId: "t" });
    const unhandled = vi.fn();
    process.on("unhandledRejection", unhandled);
    try {
      await expect(
        agent.runAgent(
          { runId: "r" },
          {
            async onRunFinalized() {
              await Promise.resolve();
              throw new Error("finalizer boom");
            },
          },
        ),
      ).rejects.toThrow("run boom");
      await new Promise((r) => setTimeout(r, 5));
      expect(unhandled).not.toHaveBeenCalled();
    } finally {
      process.off("unhandledRejection", unhandled);
    }
  });
});
