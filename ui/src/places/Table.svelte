<script lang="ts">
  // A table: its contract, owner, quality results, lineage, policy, retention — and what is not tracked.
  import Symbol from "../components/Symbol.svelte";
  import Rules from "../components/Rules.svelte";
  import { ApiError, get, isRestricted, post, type Erasure, type LastPublishable, type Report, type TableFacts } from "../lib/api";
  import { bytes, duration, num, plural } from "../lib/format";

  let { name }: { name: string } = $props();
  let facts = $state<TableFacts | null>(null);
  let failure = $state<string | null>(null);
  let reports = $state<Report[] | null>(null);
  let checking = $state<string | null>(null); // the ref being checked ("" = current snapshot)
  let checkFailure = $state<string | null>(null);
  let refVerdicts = $state<Record<string, Report[]>>({});
  let last = $state<LastPublishable | null>(null);
  let subject = $state("");
  let erasure = $state<Erasure | null>(null);
  let erasing = $state(false);
  let erasureFailure = $state<string | null>(null);

  // Where rows matching the predicate are still readable: main and every retained snapshot.
  async function checkErasure(e: Event) {
    e.preventDefault();
    if (!facts || !subject.trim()) return;
    erasing = true;
    erasureFailure = null;
    try {
      erasure = await post<Erasure>("/v1/erasure", { table: facts.table, where: subject });
    } catch (err) {
      erasure = null;
      erasureFailure = err instanceof ApiError ? err.message : String(err);
    } finally {
      erasing = false;
    }
  }
  const until = (h: Erasure["present_in"][number]) =>
    h.held_by === "main"
      ? "on main"
      : h.held_by === "expiry"
        ? h.expires_after
          ? `expires after ${new Date(h.expires_after).toLocaleString()}`
          : "kept among the newest snapshots for now"
        : h.expires_after
          ? `held by ${h.held_by} until ${new Date(h.expires_after).toLocaleString()}`
          : `held by ${h.held_by} until it is removed`;
  let finding = $state(false);

  // The newest snapshot of main that passes: what to read while main is broken.
  async function findLast() {
    if (!facts) return;
    finding = true;
    checkFailure = null;
    try {
      last = await get<LastPublishable>(`/v1/quality/last-publishable?table=${encodeURIComponent(facts.table)}`);
    } catch (e) {
      checkFailure = e instanceof ApiError ? e.message : String(e);
    } finally {
      finding = false;
    }
  }
  const snapshotQuery = (id: string) => {
    const dot = name.lastIndexOf(".");
    return `select * from ${ident(name.slice(0, dot))}.${ident(`${name.slice(dot + 1)}@snapshot-id=${id}`)} limit 100`;
  };

  $effect(() => {
    const dot = name.lastIndexOf(".");
    facts = null;
    failure = null;
    reports = null;
    refVerdicts = {};
    get<TableFacts>(`/v1/tables/${encodeURIComponent(name.slice(0, dot))}/${encodeURIComponent(name.slice(dot + 1))}`)
      .then((f) => (facts = f))
      .catch((e) => (failure = e instanceof ApiError ? e.message : String(e)));
  });

  const masked = $derived(new Map(facts?.restrictions.masks ?? []));
  const summary = $derived(facts?.snapshot?.summary ?? {});

  // Checks the current snapshot, or a branch before it is published (write-audit-publish).
  async function check(ref = "") {
    if (!facts || checking !== null) return;
    checking = ref;
    checkFailure = null;
    try {
      reports = (await post<{ reports: Report[] }>("/v1/quality/check", ref ? { table: facts.table, ref } : { table: facts.table })).reports;
      if (ref) refVerdicts[ref] = reports;
    } catch (e) {
      checkFailure = e instanceof ApiError ? e.message : String(e);
    } finally {
      checking = null;
    }
  }

  // SQL over one ref: "namespace"."table@ref", each part a quoted identifier.
  const ident = (s: string) => `"${s.replaceAll('"', '""')}"`;
  const refQuery = (ref: string) => {
    const dot = name.lastIndexOf(".");
    return `select * from ${ident(name.slice(0, dot))}.${ident(`${name.slice(dot + 1)}@${ref}`)} limit 100`;
  };
  const failures = (rs: Report[]) => rs.flatMap((r) => r.results).filter((x) => x.blocking && (x.status === "failed" || x.status === "error")).length;
  const others = $derived((facts?.refs ?? []).filter((r) => r.name !== "main"));

</script>

<div class="table">
  <header>
    <p class="crumb muted"><a href="#/tables">Tables</a> <Symbol name="chevron-right" size={12} /> {name.slice(0, name.lastIndexOf("."))}</p>
    <h1 class="mono">{name.slice(name.lastIndexOf(".") + 1)}</h1>
    {#if facts}
      <p class="chips">
        {#if isRestricted(facts.restrictions)}<span class="state restricted"><Symbol name="lock" size={12} />restricted for you</span>{:else}<span class="state allowed"><Symbol name="shield-check" size={12} />full view</span>{/if}
        <span class="chip">{facts.format_version.toLowerCase()}</span>
        <span class="chip">{facts.planning} planning</span>
        {#if facts.owner}<span class="chip"><Symbol name="person" size={12} />{facts.owner}</span>{/if}
        {#each facts.products ?? [] as p}<a class="chip product" href={`#/products?id=${encodeURIComponent(p.id)}`}><Symbol name="catalog" size={12} />{p.name}</a>{/each}
      </p>
    {/if}
  </header>

  {#if failure}
    <p class="state denied" role="alert"><Symbol name="warning" size={12} />{failure}</p>
  {:else if !facts}
    <div class="card"><span class="skeleton" style="width: 60%"></span><span class="skeleton" style="width: 40%; margin-top: 10px"></span></div>
  {:else}
    <div class="grid">
      <section class="card" aria-labelledby="t-snap">
        <h2 class="section-title" id="t-snap"><Symbol name="snapshot" size={12} /> Current snapshot</h2>
        {#if facts.snapshot}
          <dl>
            <dt>Snapshot</dt><dd class="mono">{facts.snapshot.id}</dd>
            <dt>Committed</dt><dd>{new Date(facts.snapshot.timestamp_ms).toLocaleString()} · {facts.snapshot.operation}</dd>
            {#if facts.snapshot.summary}
              <dt>Rows</dt><dd class="num">{num(Number(summary["total-records"] ?? 0))}</dd>
              <dt>Data files</dt><dd class="num">{num(Number(summary["total-data-files"] ?? 0))} · {bytes(summary["total-files-size"])}</dd>
            {:else}
              <dt>Rows</dt><dd class="muted">not shown: you see only some of them</dd>
            {/if}
            <dt>History</dt><dd>{plural(facts.snapshots, "snapshot")} kept</dd>
            {#if facts.table_uuid}<dt>Table UUID</dt><dd class="mono uuid">{facts.table_uuid}</dd>{/if}
          </dl>
        {:else}
          <p class="muted">No data yet.</p>
        {/if}
      </section>

      <section class="card" aria-labelledby="t-policy">
        <h2 class="section-title" id="t-policy"><Symbol name="shield" size={12} /> Policy for you</h2>
        {#if facts.restrictions.row_filter}
          <p class="state restricted"><Symbol name="filter" size={12} />Rows filtered{facts.restrictions.row_filter_columns.length ? ` on ${facts.restrictions.row_filter_columns.join(", ")}` : ""}</p>
        {:else}
          <p class="state allowed"><Symbol name="check" size={12} />All rows visible</p>
        {/if}
        {#if masked.size}
          <p class="state restricted"><Symbol name="eye-slash" size={12} />{plural(masked.size, "column")} masked</p>
        {/if}
        <p class="muted small">The catalog decides; berglens enforces it on every read before your query sees a value. Filter values are never shown.</p>
      </section>

      <section class="card" aria-labelledby="t-retention">
        <h2 class="section-title" id="t-retention"><Symbol name="clock" size={12} /> Retention</h2>
        <dl>
          <dt>Snapshot age</dt><dd>{duration(facts.retention.max_snapshot_age_ms) ?? "catalog default"}</dd>
          <dt>Keep at least</dt><dd>{facts.retention.min_snapshots_to_keep ?? "catalog default"}</dd>
        </dl>
      </section>
    </div>

    {#if others.length}
      <section class="card" aria-labelledby="t-refs">
        <h2 class="section-title" id="t-refs"><Symbol name="versions" size={12} /> Branches and tags</h2>
        <div class="scroll">
          <table>
            <thead><tr><th scope="col">Ref</th><th scope="col">Snapshot</th><th scope="col">Committed</th><th scope="col" class="num">Rows</th><th scope="col">Verdict</th><th scope="col"><span class="sr-only">Actions</span></th></tr></thead>
            <tbody>
              {#each others as r}
                <tr>
                  <td><span class="mono">{r.name}</span> <span class="chip">{r.type}</span></td>
                  <td class="mono muted">{r.snapshot_id ?? "—"}</td>
                  <td class="muted">{r.timestamp_ms ? new Date(r.timestamp_ms).toLocaleString() : "—"}</td>
                  <td class="num">{r.records ? num(Number(r.records)) : "—"}</td>
                  <td>
                    {#if refVerdicts[r.name]}
                      {@const n = failures(refVerdicts[r.name]!)}
                      {#if n === 0}<span class="state allowed"><Symbol name="check" size={12} />publishable</span>{:else}<span class="state denied"><Symbol name="xmark" size={12} />{plural(n, "blocking failure")}</span>{/if}
                    {/if}
                  </td>
                  <td><div class="actions">
                    <a class="btn" href={`#/ask?q=${encodeURIComponent(refQuery(r.name))}`}><Symbol name="ask" size={14} />Query</a>
                    {#if facts.contracts.length}
                      <button class="btn" onclick={() => check(r.name)} disabled={checking !== null} aria-label={`Run contract checks on ${r.name}`}><Symbol name="check" size={14} />{checking === r.name ? "Checking…" : "Check"}</button>
                    {/if}
                  </div></td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
        <p class="muted small">Read any of them with <span class="mono">"{name.slice(name.lastIndexOf(".") + 1)}@ref"</span>. Checking a branch before it is published is write-audit-publish; the policy for you applies to every snapshot.</p>
      </section>
    {/if}

    <section class="card" aria-labelledby="t-erasure">
      <h2 class="section-title" id="t-erasure"><Symbol name="eye-slash" size={12} /> Erasure check</h2>
      <form class="erasure" onsubmit={checkErasure}>
        <label for="erasure-where" class="sr-only">Rows of the subject, as a condition on this table's columns</label>
        <input id="erasure-where" class="mono" bind:value={subject} placeholder="customer_id = 'C1'" autocomplete="off" spellcheck="false" />
        <button class="btn" type="submit" disabled={erasing || !subject.trim()}>{erasing ? "Checking…" : "Is it gone?"}</button>
      </form>
      {#if erasureFailure}<p class="state denied" role="alert"><Symbol name="warning" size={12} />{erasureFailure}</p>{/if}
      {#if erasure}
        <div aria-live="polite">
          <p class="verdict">
            {#if erasure.erased}
              <span class="state allowed"><Symbol name="check" size={12} />erased — in none of {erasure.scanned} retained snapshots</span>
            {:else if erasure.present_in.length}
              <span class="state denied"><Symbol name="xmark" size={12} />still readable in {plural(erasure.present_in.length, "snapshot")}</span>
            {:else}
              <span class="state restricted"><Symbol name="warning" size={12} />no match found, but no proof</span>
            {/if}
            <span class="muted small">main now: {erasure.main_rows === null ? "not counted" : plural(erasure.main_rows, "row")}</span>
          </p>
          {#if erasure.present_in.length}
            <ul class="holdings">
              {#each erasure.present_in as h}
                <li>
                  <span class="mono small">{h.snapshot_id}</span>
                  <span class="muted small">{new Date(h.committed_at).toLocaleDateString()}</span>
                  <span>{plural(h.rows, "row")}</span>
                  <span class={`state ${h.held_by === "expiry" ? "restricted" : "denied"}`}>{until(h)}</span>
                </li>
              {/each}
            </ul>
          {/if}
          {#if erasure.caveat}<p class="muted small">{erasure.caveat}</p>{/if}
        </div>
      {:else}
        <p class="muted small">Deleting rows does not erase them: older snapshots keep them until expiry removes those snapshots, and tags keep them for as long as the tag exists. Checks main and every retained snapshot, and counts rows without showing them.</p>
      {/if}
    </section>

    <section class="card" aria-labelledby="t-schema">
      <h2 class="section-title" id="t-schema"><Symbol name="table" size={12} /> Schema · {plural(facts.schema.length, "column")}</h2>
      <div class="scroll">
        <table>
          <thead><tr><th scope="col">Column</th><th scope="col">Type</th><th scope="col">Required</th><th scope="col">For you</th></tr></thead>
          <tbody>
            {#each facts.schema as f}
              <tr>
                <td class="mono">{f.name}{#if f.doc}<span class="muted doc">{f.doc}</span>{/if}</td>
                <td class="mono muted">{f.type}</td>
                <td>{f.required ? "yes" : ""}</td>
                <td>{#if masked.has(f.name)}<span class="state restricted"><Symbol name="eye-slash" size={12} />{masked.get(f.name)}</span>{/if}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    </section>

    <div class="grid">
      <section class="card" aria-labelledby="t-contract">
        <h2 class="section-title" id="t-contract"><Symbol name="contract" size={12} /> Data contracts</h2>
        {#if facts.contracts.length}
          <ul>
            {#each facts.contracts as c}<li><span class="mono">{c.id}</span>{#if c.version}<span class="chip">v{c.version}</span>{/if}<span class="muted">{plural(c.rules, "rule")}</span></li>{/each}
          </ul>
          <div class="actions-row">
            <button class="btn" onclick={() => check()} disabled={checking !== null}><Symbol name="check" size={14} />{checking === "" ? "Checking…" : "Run checks"}</button>
            <button class="btn" onclick={findLast} disabled={finding} title="Walk main back to the newest snapshot that passes"><Symbol name="restore" size={14} />{finding ? "Looking…" : "Last publishable"}</button>
          </div>
          {#if last}
            <p class="verdict" aria-live="polite">
              {#if last.snapshot_id}
                <span class="state allowed"><Symbol name="check" size={12} />{last.behind === 0 ? "main is publishable" : `last publishable: ${last.behind} ${last.behind === 1 ? "snapshot" : "snapshots"} behind main`}</span>
                <span class="muted small mono">{last.snapshot_id}</span>
                {#if last.committed_at}<span class="muted small">{new Date(last.committed_at).toLocaleString()}</span>{/if}
                {#if last.behind > 0}<a class="small" href={`#/ask?q=${encodeURIComponent(snapshotQuery(last.snapshot_id))}`}>Query it</a>{/if}
              {:else}
                <span class="state denied"><Symbol name="xmark" size={12} />none of the last {last.checked} snapshots passes</span>
              {/if}
              {#if last.restricted}<span class="chip"><Symbol name="lock" size={12} />your rows</span>{/if}
            </p>
          {/if}
          {#if checkFailure}<p class="state denied" role="alert"><Symbol name="warning" size={12} />{checkFailure}</p>{/if}
          {#each reports ?? [] as r}
            <p class="verdict">
              {#if r.publishable}<span class="state allowed"><Symbol name="check" size={12} />publishable</span>{:else}<span class="state denied"><Symbol name="xmark" size={12} />not publishable</span>{/if}
              {#if r.ref}<span class="chip mono">@{r.ref}</span>{/if}
              {#if r.coverage === "restricted"}<span class="chip"><Symbol name="lock" size={12} />your rows</span>{/if}
              <span class="muted small">snapshot {r.snapshot_id ?? "—"} · {r.elapsed_ms} ms</span>
            </p>
            <Rules results={r.results} />
          {/each}
        {:else}
          <p class="muted">No contract covers this table.</p>
        {/if}
      </section>

      <section class="card" aria-labelledby="t-metrics">
        <h2 class="section-title" id="t-metrics"><Symbol name="metric" size={12} /> Metrics</h2>
        {#if facts.metrics.length}
          <ul>{#each facts.metrics as m}<li><a class="mono" href={`#/ask?q=${encodeURIComponent(m)}`}>{m}</a></li>{/each}</ul>
        {:else}
          <p class="muted">No metric is defined on this table.</p>
        {/if}
      </section>

      <section class="card" aria-labelledby="t-lineage">
        <h2 class="section-title" id="t-lineage"><Symbol name="lineage" size={12} /> Lineage</h2>
        {#if facts.lineage.length}
          <ul>
            {#each facts.lineage as e}
              <li>
                <span class={`state ${e.type === "COMPLETE" && !e.failed ? "allowed" : "denied"}`}>{e.type.toLowerCase()}</span>
                <span class="mono small">{e.job}</span>
                <span class="muted small">{new Date(e.time).toLocaleString()} · {e.passed} passed, {e.failed} failed</span>
              </li>
            {/each}
          </ul>
        {:else}
          <p class="muted">No runs recorded yet.</p>
        {/if}
      </section>
    </div>
  {/if}
</div>

<style>
  .table {
    max-width: 1080px;
    margin: 0 auto;
    display: grid;
    gap: var(--s4);
  }
  .crumb {
    display: flex;
    align-items: center;
    gap: 4px;
    margin: var(--s4) 0 0;
  }
  .crumb a {
    color: var(--accent-ink);
    text-decoration: none;
  }
  h1 {
    font: 700 28px/1.2 var(--mono);
    letter-spacing: -0.02em;
    margin: var(--s2) 0;
  }
  .chips {
    display: flex;
    flex-wrap: wrap;
    gap: var(--s2);
    margin: 0;
  }
  .chip {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    padding: 2px 8px;
    border-radius: 999px;
    background: var(--fill);
    color: var(--text-2);
    font-size: 12px;
  }
  a.product {
    color: var(--accent-ink);
    text-decoration: none;
  }
  .grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
    gap: var(--s4);
  }
  .section-title {
    display: flex;
    gap: 6px;
    align-items: center;
  }
  dl {
    display: grid;
    grid-template-columns: auto 1fr;
    gap: 6px var(--s4);
    margin: 0;
  }
  dt {
    color: var(--muted);
  }
  dd {
    margin: 0;
  }
  .small {
    font-size: 12px;
  }
  .scroll {
    overflow: auto;
  }
  table {
    width: 100%;
    border-collapse: collapse;
  }
  th {
    text-align: left;
    font: 600 11px/1 var(--font);
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--muted);
    padding: 6px 8px;
  }
  td {
    padding: 6px 8px;
    border-top: 0.5px solid var(--separator);
  }
  .doc {
    margin-left: var(--s2);
    font-family: var(--font);
  }
  ul {
    list-style: none;
    margin: 0 0 var(--s3);
    padding: 0;
    display: grid;
    gap: 6px;
  }
  li {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px 10px;
  }
  a {
    color: var(--accent-ink);
    text-decoration: none;
  }
  a:hover {
    text-decoration: underline;
  }
  .uuid {
    overflow-wrap: anywhere;
  }
  .erasure {
    display: flex;
    gap: var(--s2);
    margin-bottom: var(--s3);
  }
  .erasure input {
    flex: 1;
  }
  .holdings li {
    display: flex;
    flex-wrap: wrap;
    gap: 6px 10px;
    align-items: center;
  }
  .actions-row {
    display: flex;
    flex-wrap: wrap;
    gap: var(--s2);
  }
  .actions {
    display: flex;
    gap: var(--s2);
    justify-content: flex-end;
  }
  .num {
    text-align: right;
    font-variant-numeric: tabular-nums;
  }
  .verdict {
    display: flex;
    flex-wrap: wrap;
    overflow-wrap: anywhere;
    align-items: center;
    gap: var(--s2);
    margin: var(--s4) 0 var(--s2);
  }
</style>
