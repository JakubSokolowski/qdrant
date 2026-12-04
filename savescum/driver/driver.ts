import * as sdk from "./savescum.ts";

const NODES = (
  process.env.QDRANT_NODES ?? "http://qdrant1:6333,http://qdrant2:6333,http://qdrant3:6333"
)
  .split(",")
  .map((s) => s.trim().replace(/\/+$/, ""))
  .filter(Boolean);

const COLLECTION = "test_col";
const WORKER_COUNT = 3;

interface ApiResp {
  transportOk: boolean;
  status: number;
  json: Record<string, unknown> | null;
}

async function req(
  baseUrl: string,
  method: string,
  path: string,
  body?: unknown,
  timeoutMs = 800
): Promise<ApiResp> {
  try {
    const res = await fetch(`${baseUrl}${path}`, {
      method,
      headers: body !== undefined ? { "content-type": "application/json" } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
    let json: Record<string, unknown> | null = null;
    try {
      json = (await res.json()) as Record<string, unknown>;
    } catch {
      json = null;
    }
    return { transportOk: true, status: res.status, json };
  } catch {
    return { transportOk: false, status: 0, json: null };
  }
}

async function waitForClusterReady(): Promise<void> {
  console.log(`driver: waiting for ${NODES.length} qdrant nodes to form cluster`);
  for (let attempt = 1; attempt <= 300; attempt++) {
    let allHealthy = true;
    for (const node of NODES) {
      const h = await req(node, "GET", "/cluster", undefined, 500);
      if (!h.transportOk || h.status !== 200 || !h.json) {
        allHealthy = false;
        break;
      }
      const result = h.json.result as Record<string, unknown> | undefined;
      const peers = result?.peers as Record<string, unknown> | undefined;
      const raft = result?.raft_info as Record<string, unknown> | undefined;
      const peerCount = peers ? Object.keys(peers).length : 0;
      const leader = Number(raft?.leader ?? 0);
      if (result?.status !== "enabled" || peerCount < NODES.length || leader === 0) {
        allHealthy = false;
        break;
      }
    }
    if (allHealthy) {
      console.log(`driver: 3-node cluster healthy attempt=${attempt}`);
      return;
    }
    await Bun.sleep(100);
  }
  throw new Error("timed out waiting for 3-node qdrant cluster");
}

async function initCollection(): Promise<void> {
  for (let attempt = 1; attempt <= 40; attempt++) {
    const create = await req(
      NODES[0],
      "PUT",
      `/collections/${COLLECTION}?timeout=10`,
      {
        vectors: { size: 4, distance: "Cosine" },
        shard_number: 1,
        replication_factor: 3,
        write_consistency_factor: 2,
      },
      3000
    );
    if (create.transportOk && (create.status === 200 || create.status === 409)) {
      for (let w = 1; w <= 100; w++) {
        const info = await req(NODES[0], "GET", `/collections/${COLLECTION}/cluster`, undefined, 800);
        const cfg = await req(NODES[0], "GET", `/collections/${COLLECTION}`, undefined, 800);
        if (info.transportOk && info.status === 200 && info.json && cfg.transportOk && cfg.status === 200 && cfg.json) {
          const result = info.json.result as Record<string, unknown> | undefined;
          const local = (result?.local_shards as Array<{ state?: string }> | undefined) ?? [];
          const remote = (result?.remote_shards as Array<{ state?: string }> | undefined) ?? [];
          const activeCount = [...local, ...remote].filter((s) => s.state === "Active").length;
          if (activeCount >= 3) {
            const params = ((cfg.json.result as Record<string, unknown>)?.config as Record<string, unknown>)?.params as Record<string, unknown>;
            console.log(
              `driver: collection ${COLLECTION} ready active=${activeCount} rf=${params?.replication_factor} wcf=${params?.write_consistency_factor}`
            );
            return;
          }
        }
        await Bun.sleep(80);
      }
    }
    await Bun.sleep(100);
  }
  throw new Error("failed to create replicated collection");
}

await waitForClusterReady();
await initCollection();
const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
await sdk.flush();
console.log(`driver: setup_complete sent, starting 3-node Qdrant ${prepared.engine} workload`);

// 1. Clean monotonic points: each worker owns a current monotonic ID.
// If ANY write to the current ID fails/times out ambiguously, we retire that ID from
// strict version-rollback checking (so no late in-flight HTTP request can ever overwrite
// a newer version!) and rotate to a fresh ID, while STILL checking that an already-acked
// ID NEVER vanishes completely (we never delete monotonic IDs!).
interface MonoTracker {
  id: number;
  ackedVer: number;
  nextVer: number;
  clean: boolean; // true iff ZERO failed/timed-out requests were ever sent to this ID
}
let nextMonoId = 1;
const workerMono: MonoTracker[] = Array.from({ length: WORKER_COUNT + 1 }, () => ({
  id: nextMonoId++,
  ackedVer: 0,
  nextVer: 0,
  clean: true,
}));
const allAckedMonoIds = new Map<number, { ackedVer: number; clean: boolean; ackedOnNode: string }>();

// 2. Append-only confirmed points: IDs 10000+, inserted ONCE, NEVER updated, NEVER deleted.
const ackedAppendIds = new Map<number, { tag: string; ackedOnNode: string }>();
let appendSeq = 0;

// 3. Clean delete-tombstone slots: IDs 50000+. Each slot is created ONCE (acked cleanly)
// and then deleted ONCE (acked cleanly) — NEVER re-created, so no stale in-flight create
// can ever resurrect a deleted slot!
let nextSlotId = 50000;
const liveCleanSlots: Array<{ id: number; ver: number }> = [];
const deletedCleanSlots = new Map<number, { ver: number; deletedOnNode: string }>();

function isWriteCompleted(res: ApiResp): boolean {
  if (!res.transportOk || res.status !== 200 || !res.json) return false;
  if (res.json.status !== "ok") return false;
  const result = res.json.result as Record<string, unknown> | undefined;
  return result?.status === "completed";
}

function makeVec(seed: number): number[] {
  return [
    ((seed % 97) + 1) / 100,
    (((seed * 7) % 89) + 1) / 100,
    (((seed * 13) % 83) + 1) / 100,
    (((seed * 19) % 79) + 1) / 100,
  ];
}

async function dumpClusterDiagnostic(tag: string, probeIds: number[]): Promise<void> {
  for (const n of NODES) {
    const cl = await req(n, "GET", `/collections/${COLLECTION}/cluster`, undefined, 400);
    const raftRes = await req(n, "GET", "/cluster", undefined, 400);
    const localRead = await req(
      n,
      "POST",
      `/collections/${COLLECTION}/points?consistency=1`,
      { ids: probeIds, with_payload: true, with_vector: false },
      400
    );
    const majRead = await req(
      n,
      "POST",
      `/collections/${COLLECTION}/points?consistency=majority`,
      { ids: probeIds, with_payload: true, with_vector: false },
      400
    );
    if (cl.transportOk && cl.status === 200 && cl.json?.result) {
      const r = cl.json.result as Record<string, unknown>;
      const loc = ((r.local_shards as Array<Record<string, unknown>>) ?? [])
        .map((s) => `s${s.shard_id}:${s.state}:n${s.points_count}`)
        .join(",");
      const rem = ((r.remote_shards as Array<Record<string, unknown>>) ?? [])
        .map((s) => `p${String(s.peer_id).slice(-4)}:${s.state}`)
        .join(",");
      console.error(`DIAG_SHARDS[${tag}] ${n} peer=${String(r.peer_id).slice(-4)} local=[${loc}] remote=[${rem}]`);
    } else {
      console.error(`DIAG_SHARDS[${tag}] ${n} err=${cl.status}`);
    }
    if (raftRes.transportOk && raftRes.status === 200 && raftRes.json?.result) {
      const r = raftRes.json.result as Record<string, unknown>;
      const ri = (r.raft_info as Record<string, unknown>) ?? {};
      console.error(
        `DIAG_RAFT[${tag}] ${n} term=${ri.term} commit=${ri.commit} pending=${ri.pending_operations} leader=${String(ri.leader).slice(-4)} role=${ri.role}`
      );
    }
    const fmtPts = (res: ApiResp) =>
      res.transportOk && res.status === 200
        ? JSON.stringify(
            ((res.json?.result as Array<{ id: number; payload?: Record<string, unknown> }>) ?? []).map((p) => ({
              id: p.id,
              ver: p.payload?.ver,
            }))
          )
        : `err:${res.status}`;
    console.error(`DIAG_PTS[${tag}] ${n} c1=${fmtPts(localRead)} maj=${fmtPts(majRead)}`);
  }
}

async function opMonotonicUpsert(workerId: number): Promise<void> {
  const tracker = workerMono[workerId];
  tracker.nextVer += 1;
  const targetVer = tracker.nextVer;
  const node = sdk.randomChoice(NODES);
  const tag = `m_${tracker.id}_v${targetVer}_${sdk.randomU32().toString(16)}`;
  const res = await req(
    node,
    "PUT",
    `/collections/${COLLECTION}/points?wait=true&ordering=strong`,
    {
      points: [
        {
          id: tracker.id,
          vector: makeVec(targetVer + tracker.id * 31),
          payload: { kind: "mono", owner: workerId, ver: targetVer, tag },
        },
      ],
    },
    1000
  );
  if (isWriteCompleted(res)) {
    tracker.ackedVer = targetVer;
    allAckedMonoIds.set(tracker.id, {
      ackedVer: targetVer,
      clean: tracker.clean,
      ackedOnNode: node,
    });
    sdk.reachable("mono_upsert_acked");
    sdk.explore("mono_ver_bucket", String(Math.min(25, targetVer)));
  } else {
    // Ambiguous/failed write: mark old ID unclean for version-rollback (still checked for non-vanishing)
    // and start a fresh clean ID so future monotonic updates have zero in-flight ambiguity.
    const existing = allAckedMonoIds.get(tracker.id);
    if (existing) {
      existing.clean = false;
    }
    workerMono[workerId] = {
      id: nextMonoId++,
      ackedVer: 0,
      nextVer: 0,
      clean: true,
    };
    sdk.reachable("mono_upsert_failed");
  }
}

async function opAppendUpsert(workerId: number): Promise<void> {
  appendSeq += 1;
  const id = 10000 + appendSeq;
  const node = sdk.randomChoice(NODES);
  const tag = `app_${id}_w${workerId}_${sdk.randomU32().toString(16)}`;
  const res = await req(
    node,
    "PUT",
    `/collections/${COLLECTION}/points?wait=true&ordering=strong`,
    {
      points: [
        {
          id,
          vector: makeVec(id),
          payload: { kind: "append", tag, seq: appendSeq },
        },
      ],
    },
    1000
  );
  if (isWriteCompleted(res)) {
    ackedAppendIds.set(id, { tag, ackedOnNode: node });
    sdk.reachable("append_upsert_acked");
    sdk.explore("append_count_bucket", String(Math.min(25, ackedAppendIds.size)));
  }
}

async function opCleanSlotLifecycle(workerId: number): Promise<void> {
  const shouldDelete = liveCleanSlots.length > 0 && sdk.randomInt(2) === 0;
  const node = sdk.randomChoice(NODES);
  if (!shouldDelete) {
    const id = nextSlotId++;
    const ver = 1;
    const res = await req(
      node,
      "PUT",
      `/collections/${COLLECTION}/points?wait=true&ordering=strong`,
      {
        points: [
          {
            id,
            vector: makeVec(id),
            payload: { kind: "slot", ver, owner: workerId },
          },
        ],
      },
      1000
    );
    // ONLY add to liveCleanSlots if create was cleanly acknowledged (no in-flight create!)
    if (isWriteCompleted(res)) {
      liveCleanSlots.push({ id, ver });
      sdk.reachable("slot_create_acked");
    }
  } else {
    const idx = sdk.randomInt(liveCleanSlots.length);
    const slot = liveCleanSlots.splice(idx, 1)[0];
    if (!slot) return;
    const res = await req(
      node,
      "POST",
      `/collections/${COLLECTION}/points/delete?wait=true&ordering=strong`,
      { points: [slot.id] },
      1000
    );
    if (isWriteCompleted(res)) {
      deletedCleanSlots.set(slot.id, { ver: slot.ver, deletedOnNode: node });
      sdk.reachable("slot_delete_acked");
    }
  }
}

interface PointRecord {
  id: number;
  payload?: Record<string, unknown>;
}

let dumpedDiagCount = 0;

async function opAudit(workerId: number): Promise<void> {
  // Snapshot ground-truth expectations BEFORE reading
  const expMono = Array.from(allAckedMonoIds.entries()).map(([id, info]) => ({
    id,
    ackedVer: info.ackedVer,
    clean: info.clean,
    ackedOnNode: info.ackedOnNode,
  }));
  const expAppend = Array.from(ackedAppendIds.entries());
  const expDeleted = Array.from(deletedCleanSlots.entries());

  const idsToRead: number[] = [];
  for (const m of expMono) idsToRead.push(m.id);
  for (const [id] of expAppend) idsToRead.push(id);
  for (const [id] of expDeleted) idsToRead.push(id);
  if (idsToRead.length === 0) return;

  const node = sdk.randomChoice(NODES);
  const res = await req(
    node,
    "POST",
    `/collections/${COLLECTION}/points?consistency=majority`,
    { ids: idsToRead, with_payload: true, with_vector: false },
    1000
  );
  if (!res.transportOk || res.status !== 200 || !res.json || res.json.status !== "ok") {
    sdk.reachable("audit_read_failed");
    return;
  }
  sdk.reachable("audit_read_succeeded");

  const records = (res.json.result as PointRecord[] | undefined) ?? [];
  const byId = new Map<number, PointRecord>();
  for (const r of records) {
    byId.set(Number(r.id), r);
  }

  // Invariant 1: Clean monotonic version durability (ZERO in-flight ambiguity) & never-vanishing
  for (const m of expMono) {
    const rec = byId.get(m.id);
    const gotVer = rec && rec.payload ? Number(rec.payload.ver ?? -1) : -1;
    if (!rec) {
      console.error(
        `driver[w${workerId}]: BUG acked_point_never_vanishes node=${node} id=${m.id} expectedVer=${m.ackedVer} ackedOn=${m.ackedOnNode}`
      );
      if (dumpedDiagCount < 2) {
        dumpedDiagCount += 1;
        await dumpClusterDiagnostic(`vanish_${m.id}`, [m.id]);
      }
      sdk.always("acked_point_never_vanishes", false, {
        node,
        id: m.id,
        expectedVer: m.ackedVer,
        ackedOn: m.ackedOnNode,
      });
      await sdk.flush();
    } else {
      sdk.always("acked_point_never_vanishes", true);
      if (m.clean && gotVer < m.ackedVer) {
        console.error(
          `driver[w${workerId}]: BUG acked_version_monotonic_clean node=${node} id=${m.id} expected=${m.ackedVer} got=${gotVer} ackedOn=${m.ackedOnNode}`
        );
        if (dumpedDiagCount < 2) {
          dumpedDiagCount += 1;
          await dumpClusterDiagnostic(`rollback_${m.id}`, [m.id]);
        }
        sdk.always("acked_version_monotonic_clean", false, {
          node,
          id: m.id,
          expected: m.ackedVer,
          got: gotVer,
          ackedOn: m.ackedOnNode,
        });
        await sdk.flush();
      } else if (m.clean) {
        sdk.always("acked_version_monotonic_clean", true);
      }
    }
  }

  // Invariant 2: Append-only acknowledged writes durable on majority reads (inserted once, never deleted)
  if (expAppend.length > 0) {
    const missing: number[] = [];
    let corruptTag: string | null = null;
    for (const [id, info] of expAppend) {
      const rec = byId.get(id);
      if (!rec) {
        missing.push(id);
        if (missing.length >= 3) break;
      } else if (rec.payload?.tag !== info.tag) {
        corruptTag = `id_${id}_got_${String(rec.payload?.tag)}_exp_${info.tag}`;
      }
    }
    if (missing.length > 0 || corruptTag !== null) {
      const firstMissing = missing[0];
      const ackedOn = firstMissing !== undefined ? ackedAppendIds.get(firstMissing)?.ackedOnNode ?? "?" : "?";
      console.error(
        `driver[w${workerId}]: BUG acked_points_durable node=${node} missing=${missing.join(",")} ackedOn=${ackedOn} corrupt=${corruptTag} expected=${expAppend.length}`
      );
      if (dumpedDiagCount < 2 && missing.length > 0) {
        dumpedDiagCount += 1;
        await dumpClusterDiagnostic(`missing_${missing[0]}`, missing);
      }
      sdk.always("acked_points_durable", false, {
        node,
        missing: missing.join(","),
        ackedOn,
        corrupt: corruptTag,
        expected: expAppend.length,
      });
      await sdk.flush();
    } else {
      sdk.always("acked_points_durable", true);
    }
  }

  // Invariant 3: No zombie resurrection of cleanly created then cleanly deleted points
  for (const [id, info] of expDeleted) {
    const rec = byId.get(id);
    if (rec) {
      const gotVer = Number(rec.payload?.ver ?? -1);
      console.error(
        `driver[w${workerId}]: BUG no_zombie_resurrection_clean node=${node} id=${id} deletedVer=${info.ver} gotVer=${gotVer} deletedOn=${info.deletedOnNode}`
      );
      if (dumpedDiagCount < 2) {
        dumpedDiagCount += 1;
        await dumpClusterDiagnostic(`zombie_${id}`, [id]);
      }
      sdk.always("no_zombie_resurrection_clean", false, {
        node,
        id,
        deletedVer: info.ver,
        gotVer,
        deletedOn: info.deletedOnNode,
      });
      await sdk.flush();
    } else {
      sdk.always("no_zombie_resurrection_clean", true);
    }
  }
}

async function opCheckRaftSafety(): Promise<void> {
  const results = await Promise.all(
    NODES.map(async (node) => ({
      node,
      res: await req(node, "GET", "/cluster", undefined, 500),
    }))
  );
  const leadersByTerm = new Map<number, Set<string>>();
  for (const { res } of results) {
    if (!res.transportOk || res.status !== 200 || !res.json) continue;
    const result = res.json.result as Record<string, unknown> | undefined;
    const raft = result?.raft_info as Record<string, unknown> | undefined;
    if (!raft) continue;
    const term = Number(raft.term);
    const leader = Number(raft.leader ?? 0);
    // In raft-rs, leader == 0 means no leader known yet for this term.
    if (Number.isFinite(term) && term > 0 && Number.isFinite(leader) && leader !== 0) {
      let set = leadersByTerm.get(term);
      if (!set) {
        set = new Set();
        leadersByTerm.set(term, set);
      }
      set.add(String(leader));
    }
  }
  for (const [term, leaders] of leadersByTerm.entries()) {
    if (leaders.size > 1) {
      console.error(
        `driver: BUG raft_election_safety term=${term} leaders=${Array.from(leaders).join(",")}`
      );
      sdk.always("raft_election_safety", false, {
        term,
        leaders: Array.from(leaders).join(","),
      });
      await sdk.flush();
      return;
    }
  }
  if (leadersByTerm.size > 0) {
    sdk.always("raft_election_safety", true);
  }
}

type Action = () => Promise<void>;

const WORKLOAD_FEATURES = [
  "mono_upsert",
  "append_upsert",
  "slot_lifecycle",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  if (workerId > 1) {
    await Bun.sleep(workerId * 15);
  }
  while (true) {
    const actions: Action[] = [];
    if (enabled.mono_upsert) {
      actions.push(() => opMonotonicUpsert(workerId), () => opMonotonicUpsert(workerId));
    }
    if (enabled.append_upsert) {
      actions.push(() => opAppendUpsert(workerId), () => opAppendUpsert(workerId));
    }
    if (enabled.slot_lifecycle) {
      actions.push(() => opCleanSlotLifecycle(workerId));
    }
    actions.push(
      () => opAudit(workerId),
      () => opAudit(workerId),
      () => opCheckRaftSafety()
    );
    const action = sdk.randomChoice(actions);
    await action();
    await Bun.sleep(10);
  }
}

if (prepared.engine === "legacy") {
  sdk.explore("workload_engine", "legacy");
  const allOn: Record<WorkloadFeature, boolean> = {
    mono_upsert: true,
    append_upsert: true,
    slot_lifecycle: true,
  };
  await Promise.all([
    workerLoop(1, allOn),
    workerLoop(2, allOn),
    workerLoop(3, allOn),
  ]);
} else if (prepared.engine === "swarm") {
  sdk.explore("workload_engine", "swarm");
  const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 1,
    allOnProbability: 0.15,
  });
  await Promise.all([
    workerLoop(1, features),
    workerLoop(2, features),
    workerLoop(3, features),
  ]);
} else {
  await sdk.runWorkload({
    prepared,
    stepCount: 1000,
    initialState: () => ({ step: 0 }),
    rules: {
      mono_upsert: {
        weight: 2,
        apply: async (ctx, s) => {
          const w = ctx.drawInt(1, WORKER_COUNT);
          await opMonotonicUpsert(w);
          s.step += 1;
        },
      },
      append_upsert: {
        weight: 2,
        apply: async (ctx, s) => {
          const w = ctx.drawInt(1, WORKER_COUNT);
          await opAppendUpsert(w);
          s.step += 1;
        },
      },
      slot_lifecycle: {
        weight: 1,
        apply: async (ctx, s) => {
          const w = ctx.drawInt(1, WORKER_COUNT);
          await opCleanSlotLifecycle(w);
          s.step += 1;
        },
      },
    },
    invariants: {
      audit_and_raft: {
        pauseFaults: true,
        check: async () => {
          await opAudit(1);
          await opCheckRaftSafety();
        },
      },
    },
  });
}
