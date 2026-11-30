import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { open, opendir, realpath, type FileHandle } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import type {
  ProviderConnection,
  ProviderEvent,
  ProviderInput,
  ProviderTimelineItem,
} from "@getpaseo/plugin/server/provider";
import { z } from "zod";

const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const creation = /Created the following subagent:[\s\S]*?"conversationId"\s*:\s*"([0-9a-f-]{36})"/i;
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
  disk?: boolean;
  phase?: Outcome;
  modified?: number;
}
interface Published {
  state: Outcome;
  rows: Map<string, string>;
  lastSeen: number;
}

const MAX_LOG_BYTES = 512 * 1024;
const MAX_CHILDREN = 64;
const MAX_DEPTH = 5;
const STALE_AFTER_MS = 15 * 60_000;

function fromJson(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

// Profiles may share the configured brain. On Linux pin each directory after that
// boundary while opening its child, including across concurrent AGY file updates.
async function inDirectory<T>(
  root: string,
  parts: string[],
  run: (dir: string) => Promise<T>,
): Promise<T> {
  if (!parts.length) return run(root);
  const [name, ...rest] = parts;
  const dir = join(root, name!);
  const fd = await open(dir, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
  try {
    return await inDirectory(
      process.platform === "linux" ? "/proc/self/fd/" + fd.fd : dir,
      rest,
      run,
    );
  } finally {
    await fd.close();
  }
}

async function readBytes(fd: FileHandle, offset: number, size: number) {
  const buf = Buffer.alloc(size);
  const { bytesRead } = await fd.read(buf, 0, size, offset);
  return buf.toString("utf8", 0, bytesRead);
}

async function readLocal(root: string, parts: string[], name: string, tail = false) {
  try {
    return await inDirectory(root, parts, async (dir) => {
      const fd = await open(
        join(dir, name),
        constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
      );
      try {
        const stat = await fd.stat();
        if (!stat.isFile() || stat.nlink !== 1 || (!tail && stat.size > 128 * 1024)) return null;
        const offset = tail ? Math.max(0, stat.size - MAX_LOG_BYTES) : 0;
        let text = await readBytes(fd, offset, stat.size - offset);
        const head = offset ? await readBytes(fd, 0, 64 * 1024) : text;
        if (offset) text = text.slice(text.indexOf("\n") + 1);
        return { text, head, wholeHead: offset === 0, modified: stat.mtimeMs };
      } finally {
        await fd.close();
      }
    });
  } catch {
    return null;
  }
}

const headerRow = z.object({
  type: z.string(),
  content: z.string().optional(),
  text: z.string().optional(),
});
function ownedTranscript(head: string, wholeHead: boolean, parent: string, disk: boolean) {
  const lines = head.split("\n", 65);
  for (const line of lines.slice(0, 64)) {
    if (!line.trim()) continue;
    const row = headerRow.safeParse(fromJson(line)).data;
    if (!row) return false;
    if (row.type === "USER_INPUT") return false;
    if (row.type === "SYSTEM_MESSAGE") {
      const header = (row.content ?? row.text)?.match(
        /^\s*(?:The following is a <SYSTEM_MESSAGE>[^\n]*?\.\s*)?(?:<SYSTEM_MESSAGE>\s*)?\[Message\]\s+([^\r\n]*)/,
      )?.[1];
      const sender = header
        ?.split(/(?:^|\s)content=/, 1)[0]
        ?.match(/(?:^|\s)sender=([^\s]+)/)?.[1]
        ?.toLowerCase();
      return sender === parent || (disk && (!sender || sender === "system"));
    }
  }
  return disk && wholeHead && lines.length < 65;
}

async function readTranscript(brain: string, id: string, parent?: string, disk = false) {
  const file = await readLocal(brain, [id, ".system_generated", "logs"], "transcript.jsonl", true);
  if (!file) return null;
  if (parent && !ownedTranscript(file.head, file.wholeHead, parent, disk))
    return "unrelated" as const;
  const rows = new Map<number, Row>();
  for (const line of file.text.split("\n")) {
    const result = rowSchema.safeParse(fromJson(line));
    if (result.success) rows.set(result.data.step_index, result.data);
  }
  return {
    modified: file.modified,
    rows: [...rows.values()].sort((a, b) => a.step_index - b.step_index),
  };
}

const memberSchema = z.object({
  conversation_id: z.string().optional(),
  conversationId: z.string().optional(),
  name: z.string().optional(),
  role: z.string().optional(),
  subagentDescriptor: z
    .object({ role: z.string().optional(), typeName: z.string().optional() })
    .optional(),
  state: z.string().optional(),
  phase: z.string().optional(),
  desired_state: z.string().optional(),
  killed: z.union([z.boolean(), z.string()]).optional(),
});
type Member = z.infer<typeof memberSchema>;
const phases = new Map<string, Outcome>([
  ["failed", "failed"],
  ["working", "started"],
  ["running", "started"],
  ["busy", "started"],
  ["waiting", "completed"],
  ["idle", "completed"],
  ["completed", "completed"],
  ["done", "completed"],
  ["stopped", "canceled"],
  ["killed", "canceled"],
  ["terminated", "canceled"],
  ["cancelled", "canceled"],
  ["canceled", "canceled"],
]);

function memberPhase(member: Member) {
  const name = (member.state || member.phase || member.desired_state || "").trim().toLowerCase();
  if (
    member.killed === true ||
    (typeof member.killed === "string" && member.killed && member.killed !== "false")
  )
    return "canceled";
  return phases.get(name);
}
function memberTitle(member: Member, old?: Child, key?: string) {
  return (
    member.name ||
    member.subagentDescriptor?.role ||
    member.role ||
    old?.title ||
    key ||
    member.subagentDescriptor?.typeName
  )?.slice(0, 160);
}
function mergeMember(
  found: Map<string, Child>,
  value: unknown,
  key?: string,
  disk = false,
  modified?: number,
  filenameId?: string,
) {
  const member = memberSchema.safeParse(value).data;
  if (!member) return;
  const id = (member.conversation_id ?? member.conversationId)?.trim().toLowerCase();
  if (!id || !uuid.test(id) || (filenameId && filenameId !== id)) return;
  const old = found.get(id);
  const phase = memberPhase(member);
  found.set(id, {
    ...old,
    id,
    stopped: old?.stopped === true || phase === "canceled",
    disk: disk || old?.disk,
    modified: modified ?? old?.modified,
    title: memberTitle(member, old, key),
    phase: phase ?? old?.phase,
  });
}
function members(group: unknown, put: (value: unknown, key?: string) => void) {
  if (!group || typeof group !== "object") return;
  for (const [key, value] of Object.entries(group).slice(0, MAX_CHILDREN))
    put(value, Array.isArray(group) ? undefined : key);
}
async function diskMembers(brain: string, id: string, found: Map<string, Child>) {
  const base = [id, ".system_generated"];
  await inDirectory(brain, [...base, "subagents"], async (dir) => {
    const entries = await opendir(dir);
    let n = 0;
    for await (const entry of entries) {
      if (++n > MAX_CHILDREN * 3) break;
      const child = entry.name.slice(0, -5).toLowerCase();
      if (!entry.isFile() || !entry.name.endsWith(".json") || !uuid.test(child)) continue;
      const f = await readLocal(dir, [], entry.name);
      if (f) mergeMember(found, fromJson(f.text), undefined, true, f.modified, child);
    }
  }).catch(() => {});
  const roster = await readLocal(brain, [...base, "swarm"], "members.json");
  if (roster) {
    const parsed = z.object({ members: z.unknown() }).safeParse(fromJson(roster.text));
    if (parsed.success)
      members(parsed.data.members, (value, key) =>
        mergeMember(found, value, key, true, roster.modified),
      );
  }
}

function arg(value: unknown) {
  if (typeof value !== "string") return value;
  return fromJson(value) ?? value;
}

function spawnedChild(content: string, args?: Record<string, unknown>): Child | null {
  const id = creation.exec(content)?.[1]?.toLowerCase();
  if (!id || !uuid.test(id)) return null;
  const title = arg(args?.Role ?? args?.TypeName);
  const description = arg(args?.Prompt);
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
  const action = arg(args?.Action ?? args?.action);
  if (action !== "kill" && action !== "kill_all") return;
  const name = arg(args?.name);
  if (action === "kill" && typeof name === "string") {
    for (const child of found.values())
      if (child.title?.toLowerCase() === name.toLowerCase()) child.stopped = true;
  }
  const ids =
    action === "kill_all"
      ? [...found.keys()]
      : arg(args?.ConversationIds ?? args?.conversation_ids);
  if (!Array.isArray(ids)) return;
  for (const id of ids) {
    const child = typeof id === "string" ? found.get(id.toLowerCase()) : undefined;
    if (child) child.stopped = true;
  }
}

function swarmOutput(content: string, found: Map<string, Child>) {
  const result = fromJson(content.match(/[[{][\s\S]*[\]}]/)?.[0] ?? "");
  const put = (value: unknown, name?: string) => mergeMember(found, value, name);
  if (Array.isArray(result)) return members(result, put);
  if (!result || typeof result !== "object") return;
  put(result);
  for (const key of ["added", "members", "workers", "spawned"])
    members((result as Record<string, unknown>)[key], put);
}

function descendants(rows: readonly Row[]): Map<string, Child> {
  const found = new Map<string, Child>();
  let calls: NonNullable<Row["tool_calls"]> = [];
  for (const row of rows) {
    if (row.type === "PLANNER_RESPONSE") {
      calls = [...(row.tool_calls ?? [])];
      continue;
    }
    if (row.type !== "GENERIC") continue;
    const call = calls.shift();
    if (!call || (row.status && row.status !== "DONE")) continue;
    if (call.name === "invoke_subagent" && row.content) {
      const child = spawnedChild(row.content, call.args);
      if (child && !found.has(child.id)) found.set(child.id, child);
    } else if (
      call.name === "swarm" &&
      arg(call.args?.action ?? call.args?.Action) === "add" &&
      row.content
    ) {
      swarmOutput(row.content, found);
    } else if (call.name === "manage_subagents" || call.name === "swarm") {
      stopReportedChildren(call.args, found);
    }
  }
  return found;
}

type Transcript = Exclude<Awaited<ReturnType<typeof readTranscript>>, "unrelated">;

function childOutcome(child: Child, log: Transcript, parentLog: Transcript) {
  return outcome(
    log?.rows ?? [],
    child,
    log?.modified ?? child.modified ?? parentLog?.modified ?? 0,
  );
}

function waiting(rows: Row[], last?: Row) {
  const planner =
    last?.type === "GENERIC" ? rows.findLast((row) => row.type === "PLANNER_RESPONSE") : last;
  return (
    planner?.tool_calls?.some((call) => call.name === "swarm_wait") ||
    (last?.type === "PLANNER_RESPONSE" && last.status === "DONE" && !last.tool_calls?.length)
  );
}
function outcome(rows: Row[], child: Child, modified: number): Outcome {
  const last = rows.at(-1);
  if ((last?.status === "ERROR" && last.type !== "GENERIC") || last?.type === "ERROR")
    return "failed";
  if (last?.status === "CANCELED" || last?.status === "INTERRUPTED" || child.stopped)
    return "canceled";
  if (child.phase === "failed" || last?.status === "FAILED") return "failed";
  if (child.phase === "completed" || waiting(rows, last)) return "completed";
  return child.phase !== "started" && Date.now() - modified > STALE_AFTER_MS
    ? "canceled"
    : "started";
}

function toolStatus(row: Row, result: boolean) {
  if (!result || row.status === "RUNNING" || row.status === "IN_PROGRESS") return "running";
  if (row.status === "FAILED" || row.status === "ERROR") return "failed";
  if (row.status === "CANCELED" || row.status === "INTERRUPTED") return "canceled";
  return "completed";
}

function relayRows(
  log: Row[],
  state: Published,
  sessionId: string,
  emit: (event: ProviderEvent) => void,
) {
  let calls: Array<{ id: string; name: string; input: string }> = [];
  const tool = (call: (typeof calls)[number], row: Row, result: boolean) => {
    const output = result ? (row.content?.slice(0, 8192) ?? null) : null;
    const status = toolStatus(row, result);
    const item: ProviderTimelineItem = {
      type: "tool_call",
      id: call.id,
      callId: call.id,
      name: call.name,
      detail: { type: "unknown", input: call.input, output },
      ...(status === "failed" ? { status, error: output ?? "Failed" } : { status, error: null }),
    };
    return item;
  };
  const items = new Map<string, { item: ProviderTimelineItem; timestamp?: string }>();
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
      items.set(id, { timestamp, item: { id, type, text: clipped } });
    };
    const id = String(row.step_index);
    if (row.type === "PLANNER_RESPONSE") {
      emitText("thinking-" + id, row.thinking, "reasoning");
      emitText("reply-" + id, row.content, "assistant_message");
      calls = (row.tool_calls ?? []).slice(0, 32).map((c, i) => ({
        id: "tool-" + id + "-" + i,
        name: c.name,
        input: JSON.stringify(c.args ?? {}).slice(0, 8192),
      }));
      for (const call of calls) items.set(call.id, { timestamp, item: tool(call, row, false) });
    } else if (row.type === "USER_INPUT") emitText("input-" + id, row.content, "user_message");
    else if (row.type === "GENERIC") {
      const call = calls.shift();
      if (call) items.set(call.id, { timestamp, item: tool(call, row, true) });
    }
  }
  for (const [id, { item, timestamp }] of items) {
    const sig = createHash("sha256").update(JSON.stringify(item)).digest("base64url");
    if (state.rows.get(id) === sig) continue;
    state.rows.set(id, sig);
    emit({ type: "timeline.item", sessionId, timestamp, item });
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
  const lastScan = new WeakMap<Launch, number>();
  let timer: ReturnType<typeof setTimeout> | undefined;
  let scheduledAt = Infinity;
  let polling = false;
  let closed = false;
  const emit = (event: ProviderEvent) => {
    for (const listener of listeners) listener(event);
  };

  async function scan(rootId: string, root: Launch) {
    const started = Date.now();
    const resolved = await realpath(root.brain).catch(() => null);
    if (!resolved || closed || parents.get(rootId) !== root) return;
    const brain: string = resolved;
    const seen = new Set<string>([root.id]);
    const current = () => !closed && parents.get(rootId) === root;
    const children = published.get(rootId) ?? new Map<string, Published>();
    published.set(rootId, children);
    function updateChild(
      child: Child,
      childId: string,
      parentId: string,
      next: Outcome,
      rows: Row[],
    ) {
      let state = children.get(childId);
      if (!state) {
        state = { state: "started", rows: new Map(), lastSeen: Date.now() };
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
      state.lastSeen = Date.now();
      relayRows(rows, state, childId, emit);
      if (state.state !== next) {
        state.state = next;
        emit({ type: "session.turn", sessionId: childId, turnId: childId, state: next });
      }
    }

    async function scanFrom(
      parentId: string,
      conversationId: string,
      depth: number,
      parentLog: Transcript,
    ) {
      if (!current() || depth >= MAX_DEPTH) return;
      const found = descendants(parentLog?.rows ?? []);
      await diskMembers(brain, conversationId, found);
      for (const child of found.values()) {
        if (!current() || seen.size > MAX_CHILDREN) return;
        if (seen.has(child.id)) continue;
        const childId = rootId + ":agy:" + child.id;
        const snapshot = await readTranscript(brain, child.id, conversationId, child.disk);
        if (!current()) return;
        if (snapshot === "unrelated") continue;
        seen.add(child.id);
        const next = childOutcome(child, snapshot, parentLog);
        updateChild(child, childId, parentId, next, snapshot?.rows ?? []);
        if (snapshot || child.disk) await scanFrom(childId, child.id, depth + 1, snapshot);
      }
    }
    const log = await readTranscript(brain, root.id);
    await scanFrom(rootId, root.id, 0, log === "unrelated" ? null : log);
    if (!current()) return;
    for (const [id, state] of children) {
      if (state.state !== "started" || started - state.lastSeen < 15_000) continue;
      state.state = "canceled";
      emit({ type: "session.turn", sessionId: id, turnId: id, state: "canceled" });
    }
  }

  function needsScan(sessionId: string) {
    return (
      dirty.has(sessionId) ||
      runningParents.has(sessionId) ||
      [...(published.get(sessionId)?.values() ?? [])].some((child) => child.state === "started")
    );
  }

  function schedule(delay: number) {
    if (closed || polling || !parents.size) return;
    const at = Date.now() + delay;
    if (at >= scheduledAt) return;
    clearTimeout(timer);
    scheduledAt = at;
    timer = setTimeout(async () => {
      scheduledAt = Infinity;
      polling = true;
      try {
        for (const [sessionId, launch] of parents) {
          if (!needsScan(sessionId) && Date.now() - (lastScan.get(launch) ?? 0) < 8_000) continue;
          lastScan.set(launch, Date.now());
          dirty.delete(sessionId);
          await scan(sessionId, launch);
        }
      } finally {
        polling = false;
        schedule([...parents.keys()].some(needsScan) ? 2_000 : 8_000);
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
        parents.get(event.sessionId)?.id !== id.toLowerCase()
      ) {
        parents.set(event.sessionId, { ...launch, id: id.toLowerCase() });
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
