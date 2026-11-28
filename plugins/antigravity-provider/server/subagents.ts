import { constants } from "node:fs";
import { lstat, open, realpath } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import type {
  ProviderConnection,
  ProviderEvent,
  ProviderInput,
} from "@getpaseo/plugin/server/provider";
import { z } from "zod";

const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const creation = /Created the following subagent:[\s\S]*?"conversationId"\s*:\s*"([0-9a-f-]{36})"/;
const rowSchema = z.object({
  step_index: z.number().int().nonnegative(),
  type: z.string(),
  status: z.string().optional(),
  created_at: z.string().optional(),
  content: z.string().optional(),
  thinking: z.string().optional(),
  tool_calls: z
    .array(z.object({ name: z.string(), args: z.record(z.string(), z.unknown()).optional() }))
    .optional(),
});
type Row = z.infer<typeof rowSchema>;
type Outcome = "started" | "completed" | "failed" | "canceled";
type Env = Readonly<Record<string, string>>;
interface Launch {
  cwd: string;
  brain: string;
  id: string;
}
interface Child {
  id: string;
  title?: string;
  description?: string;
  stopped: boolean;
}
interface Published {
  state: Outcome;
  rows: Map<string, string>;
}

const MAX_LOG_BYTES = 512 * 1024;
const MAX_CHILDREN = 64;
const MAX_DEPTH = 4;
const STALE_AFTER_MS = 12 * 60_000;

function fromJson(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

async function readTranscript(brain: string, id: string) {
  if (!uuid.test(id)) return null;
  try {
    // The configured brain directory can itself be shared between profile and system sessions.
    // Descendants are always real directories under that explicitly configured root.
    let directory = await realpath(brain);
    for (const name of [id, ".system_generated", "logs"]) {
      directory = join(directory, name);
      if (!(await lstat(directory)).isDirectory()) return null;
    }
    const fd = await open(
      join(directory, "transcript.jsonl"),
      constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
    );
    try {
      const stat = await fd.stat();
      if (!stat.isFile()) return null;
      const start = Math.max(0, stat.size - MAX_LOG_BYTES);
      const buffer = Buffer.alloc(stat.size - start);
      const { bytesRead } = await fd.read(buffer, 0, buffer.length, start);
      const lines = buffer.toString("utf8", 0, bytesRead).split("\n");
      if (start) lines.shift();
      const rows = new Map<number, Row>();
      for (const line of lines) {
        const result = rowSchema.safeParse(fromJson(line));
        if (result.success) rows.set(result.data.step_index, result.data);
      }
      return {
        modified: stat.mtimeMs,
        rows: [...rows.values()].sort((a, b) => a.step_index - b.step_index),
      };
    } finally {
      await fd.close();
    }
  } catch {
    return null;
  }
}

function spawnedChild(content: string, args?: Record<string, unknown>): Child | null {
  const id = creation.exec(content)?.[1]?.toLowerCase();
  if (!id || !uuid.test(id)) return null;
  const title = args?.Role ?? args?.TypeName;
  const description = args?.Prompt;
  return {
    id,
    stopped: false,
    title: typeof title === "string" ? title.slice(0, 160) : undefined,
    description: typeof description === "string" ? description.slice(0, 500) : undefined,
  };
}

function stopReportedChildren(
  args: Record<string, unknown> | undefined,
  found: Map<string, Child>,
) {
  const action = args?.Action;
  if (action !== "kill" && action !== "kill_all") return;
  const ids = action === "kill_all" ? [...found.keys()] : args?.ConversationIds;
  if (!Array.isArray(ids)) return;
  for (const id of ids) {
    const child = typeof id === "string" ? found.get(id.toLowerCase()) : undefined;
    if (child) child.stopped = true;
  }
}

function descendants(rows: readonly Row[]): Child[] {
  const found = new Map<string, Child>();
  let calls: NonNullable<Row["tool_calls"]> = [];
  for (const row of rows) {
    if (row.type === "PLANNER_RESPONSE") {
      calls = [...(row.tool_calls ?? [])];
      continue;
    }
    if (row.type !== "GENERIC" || !row.content) continue;
    const call = calls.shift();
    if (row.status === "ERROR" || row.status === "FAILED") continue;
    if (call?.name === "invoke_subagent") {
      const child = spawnedChild(row.content, call.args);
      if (child && !found.has(child.id)) found.set(child.id, child);
    } else if (call?.name === "manage_subagents" && row.status === "DONE") {
      stopReportedChildren(call.args, found);
    }
  }
  return [...found.values()];
}

function outcome(last: Row | undefined, stopped: boolean, modified: number): Outcome {
  if ((last?.status === "ERROR" && last.type !== "GENERIC") || last?.type === "ERROR")
    return "failed";
  if (last?.status === "CANCELED" || last?.status === "INTERRUPTED" || stopped) return "canceled";
  if (last?.type === "PLANNER_RESPONSE" && last.status === "DONE" && !last.tool_calls?.length)
    return "completed";
  return Date.now() - modified > STALE_AFTER_MS ? "canceled" : "started";
}

function relayRows(
  log: Row[],
  state: Published,
  sessionId: string,
  emit: (event: ProviderEvent) => void,
) {
  for (const row of log.slice(-160)) {
    const timestamp =
      row.created_at && Number.isFinite(Date.parse(row.created_at))
        ? new Date(row.created_at).toISOString()
        : undefined;
    const emitText = (
      id: string,
      text: string | undefined,
      type: "user_message" | "assistant_message" | "reasoning",
    ) => {
      if (!text) return;
      const clipped = text.slice(0, 32_768);
      if (state.rows.get(id) === clipped) return;
      state.rows.set(id, clipped);
      emit({ type: "timeline.item", sessionId, timestamp, item: { id, type, text: clipped } });
    };
    const id = String(row.step_index);
    if (row.type === "PLANNER_RESPONSE") {
      emitText("thinking-" + id, row.thinking, "reasoning");
      emitText("reply-" + id, row.content, "assistant_message");
    } else if (row.type === "USER_INPUT") emitText("input-" + id, row.content, "user_message");
  }
  while (state.rows.size > 400) state.rows.delete(state.rows.keys().next().value!);
}

/** Bridge AGY's local child conversations into Paseo's provider-owned subagent stream. */
export function withAntigravitySubagents(
  connection: ProviderConnection,
  env: Env = {},
  enabled = true,
): ProviderConnection {
  if (!enabled) return connection;
  const subsession = "session.subsession";
  const capabilities = [...new Set([...connection.capabilities, subsession])];
  const listeners = new Set<(event: ProviderEvent) => void>();
  const launches = new Map<string, Omit<Launch, "id">>();
  const parents = new Map<string, Launch>();
  const published = new Map<string, Map<string, Published>>();
  const dirty = new Set<string>();
  const runningParents = new Set<string>();
  let timer: ReturnType<typeof setTimeout> | undefined;
  let polling = false;
  let closed = false;
  const emit = (event: ProviderEvent) => {
    for (const listener of listeners) listener(event);
  };

  async function scan(rootId: string, root: Launch) {
    const seen = new Set<string>([root.id]);
    const current = () => !closed && parents.get(rootId) === root;
    const children = published.get(rootId) ?? new Map<string, Published>();
    published.set(rootId, children);
    async function scanFrom(
      parentId: string,
      conversationId: string,
      depth: number,
      log?: Awaited<ReturnType<typeof readTranscript>>,
    ) {
      const parentLog = log ?? (await readTranscript(root.brain, conversationId));
      if (!current() || !parentLog || depth >= MAX_DEPTH) return;
      for (const child of descendants(parentLog.rows)) {
        if (!current() || seen.size > MAX_CHILDREN) return;
        if (seen.has(child.id)) continue;
        seen.add(child.id);
        const childId = rootId + ":agy:" + child.id;
        const snapshot = await readTranscript(root.brain, child.id);
        if (!current()) return;
        const next = outcome(
          snapshot?.rows.at(-1),
          child.stopped,
          snapshot?.modified ?? parentLog.modified,
        );
        let state = children.get(childId);
        if (!state) {
          state = { state: "started", rows: new Map() };
          children.set(childId, state);
          emit({
            type: "session.opened",
            sessionId: childId,
            parentSessionId: parentId,
            restoration: "parent",
            capabilities: [subsession],
            cwd: root.cwd,
            title: child.title,
            description: child.description,
          });
        }
        if (snapshot) relayRows(snapshot.rows, state, childId, emit);
        if (state.state !== next) {
          state.state = next;
          emit({ type: "session.turn", sessionId: childId, turnId: childId, state: next });
        }
        if (snapshot) await scanFrom(childId, child.id, depth + 1, snapshot);
      }
    }
    await scanFrom(rootId, root.id, 0);
  }

  function needsScan(sessionId: string) {
    return (
      dirty.has(sessionId) ||
      runningParents.has(sessionId) ||
      [...(published.get(sessionId)?.values() ?? [])].some((child) => child.state === "started")
    );
  }

  function schedule(delay: number) {
    if (closed || polling || ![...parents.keys()].some(needsScan)) return;
    clearTimeout(timer);
    timer = setTimeout(async () => {
      polling = true;
      try {
        for (const [sessionId, launch] of parents) {
          if (!needsScan(sessionId)) continue;
          dirty.delete(sessionId);
          await scan(sessionId, launch);
        }
      } finally {
        polling = false;
        schedule(2_000);
      }
    }, delay);
    timer.unref();
  }

  const stop = connection.onEvent((event) => {
    emit(
      event.type === "session.opened"
        ? { ...event, capabilities: [...new Set([...event.capabilities, subsession])] }
        : event,
    );
    if (!("sessionId" in event)) return;
    if (event.type === "session.opened" || event.type === "session.persistence") {
      const launch = launches.get(event.sessionId);
      const id = z.object({ sessionId: z.string() }).safeParse(event.persistence?.data)
        .data?.sessionId;
      if (
        launch &&
        typeof id === "string" &&
        uuid.test(id) &&
        parents.get(event.sessionId)?.id !== id
      ) {
        parents.set(event.sessionId, { ...launch, id });
        dirty.add(event.sessionId);
        schedule(25);
      }
    }
    if (event.type === "session.turn") {
      if (event.state === "started") runningParents.add(event.sessionId);
      else runningParents.delete(event.sessionId);
      dirty.add(event.sessionId);
      schedule(100);
    }
    if (event.type === "session.closed" || event.type === "session.runtime_failed") {
      dirty.delete(event.sessionId);
      runningParents.delete(event.sessionId);
      for (const childId of published.get(event.sessionId)?.keys() ?? []) {
        emit({ type: "session.closed", sessionId: childId });
      }
      launches.delete(event.sessionId);
      parents.delete(event.sessionId);
      published.delete(event.sessionId);
    }
  });

  return {
    version: connection.version,
    capabilities,
    async send(input: ProviderInput) {
      if (input.type === "session.open") {
        const settings = { ...env, ...input.config.env };
        const gemini = settings.GEMINI_DIR || join(settings.HOME || homedir(), ".gemini");
        launches.set(input.sessionId, {
          cwd: input.config.cwd,
          brain: join(gemini, "antigravity-cli", "brain"),
        });
      }
      await connection.send(input);
    },
    onEvent(listener) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    async close() {
      closed = true;
      clearTimeout(timer);
      stop();
      launches.clear();
      parents.clear();
      published.clear();
      dirty.clear();
      runningParents.clear();
      listeners.clear();
      await connection.close();
    },
  };
}
