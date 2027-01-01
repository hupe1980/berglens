<script lang="ts">
  // Health: every table a data contract covers, checked now as you — broken ones first, with how
  // fresh each is, how much its last write changed it, and which rules fail.
  import Symbol from "../components/Symbol.svelte";
  import Rules from "../components/Rules.svelte";
  import { ApiError, post, type Report } from "../lib/api";
  import { byUrgency, failing, freshness, volume } from "../lib/health";
  import { plural } from "../lib/format";

  let reports = $state<Report[] | null>(null);
  let hidden = $state(0);
  let failure = $state<string | null>(null);
  let noContracts = $state(false);
  let busy = $state(false);
  let checkedAt = $state<Date | null>(null);

  async function run() {
    if (busy) return;
    busy = true;
    failure = null;
    try {
      const answer = await post<{ reports: Report[]; hidden: number }>("/v1/quality/check", {});
      reports = byUrgency(answer.reports);
      hidden = answer.hidden;
      checkedAt = new Date();
    } catch (e) {
      noContracts = e instanceof ApiError && /no data contracts/i.test(e.message);
      failure = noContracts ? null : e instanceof ApiError ? e.message : String(e);
    } finally {
      busy = false;
    }
  }
  run();

  const broken = $derived((reports ?? []).filter((r) => !r.publishable).length);
</script>

<div class="health">
  <header>
    <h1>Health</h1>
    <p class="muted">Every table a data contract covers, checked now — as you, under your restrictions.</p>
  </header>

  {#if reports}
    <div class="summary" aria-live="polite">
      {#if !reports.length}
        <span class="state denied"><Symbol name="lock" size={12} />no contracted table is visible to you</span>
      {:else if broken}
        <span class="state denied"><Symbol name="xmark" size={12} />{plural(broken, "table")} not publishable</span>
      {:else}
        <span class="state allowed"><Symbol name="check" size={12} />all {plural(reports.length, "table")} publishable</span>
      {/if}
      {#if hidden}<span class="chip"><Symbol name="lock" size={12} />{plural(hidden, "more table")} not visible to you</span>{/if}
      <span class="muted">{plural(reports.length, "table")} · checked {checkedAt?.toLocaleTimeString()}</span>
      <button class="btn" onclick={run} disabled={busy}><Symbol name="restore" size={14} />{busy ? "Checking…" : "Check again"}</button>
    </div>
  {/if}

  {#if noContracts}
    <section class="card empty">
      <h2 class="section-title"><Symbol name="contract" size={12} /> No data contracts yet</h2>
      <p>Point berglens at your ODCS contracts — <span class="mono">quality.contracts</span> or <span class="mono">BERGLENS_CONTRACTS</span> — and every table they cover shows up here with its verdict, freshness and volume.</p>
    </section>
  {:else if failure}
    <p class="state denied" role="alert"><Symbol name="warning" size={12} />{failure}</p>
  {:else if !reports}
    {#each [0, 1, 2] as _}
      <div class="card row" aria-busy="true"><span class="skeleton" style="width: 30%"></span><span class="skeleton" style="width: 55%"></span></div>
    {/each}
  {:else}
    <ul class="rows">
      {#each reports as r (r.contract + r.table)}
        {@const f = freshness(r)}
        {@const v = volume(r)}
        {@const bad = failing(r)}
        <li class="card row" class:bad={!r.publishable}>
          <div class="head">
            {#if r.publishable}<span class="state allowed"><Symbol name="check" size={12} />publishable</span>{:else}<span class="state denied"><Symbol name="xmark" size={12} />not publishable</span>{/if}
            <a class="mono name" href={`#/table/${encodeURIComponent(r.table)}`}>{r.table}</a>
            <span class="chip mono">{r.contract}</span>
            {#if r.coverage === "restricted"}<span class="chip"><Symbol name="lock" size={12} />your rows</span>{/if}
          </div>
          <div class="signals">
            {#if f}<span class={`state ${f.ok ? "" : "denied"}`}><Symbol name="clock" size={12} />{f.text}</span>{/if}
            {#if v}<span class={`state ${v.ok ? "" : "denied"}`}><Symbol name="chart" size={12} />{v.text}</span>{/if}
            {#if bad.length}
              <span class="muted">fails {bad.slice(0, 3).map((x) => x.rule).join(", ")}{bad.length > 3 ? ` +${bad.length - 3} more` : ""}</span>
            {/if}
          </div>
          <details>
            <summary class="muted">{plural(r.results.length, "result")} · snapshot <span class="mono">{r.snapshot_id ?? "—"}</span></summary>
            <Rules results={r.results} />
          </details>
        </li>
      {/each}
    </ul>
  {/if}
</div>

<style>
  .health {
    max-width: 1080px;
    margin: 0 auto;
    display: grid;
    gap: var(--s4);
  }
  header h1 {
    font: 700 28px/1.2 var(--display);
    letter-spacing: -0.02em;
    margin: var(--s4) 0 var(--s2);
  }
  header p {
    margin: 0;
    font-size: 14px;
  }
  .summary {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--s3);
  }
  .summary .btn {
    margin-left: auto;
  }
  .rows {
    list-style: none;
    margin: 0;
    padding: 0;
    display: grid;
    gap: var(--s3);
  }
  .row {
    display: grid;
    gap: var(--s2);
    border-left: 3px solid var(--allowed);
  }
  .row.bad {
    border-left-color: var(--denied);
  }
  .head,
  .signals {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--s2) var(--s3);
  }
  .name {
    font-weight: 600;
    color: var(--text);
    text-decoration: none;
  }
  .name:hover {
    color: var(--accent-ink);
    text-decoration: underline;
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
  details summary {
    cursor: pointer;
    font-size: 12px;
    overflow-wrap: anywhere;
  }
  details[open] summary {
    margin-bottom: var(--s2);
  }
  .empty p {
    margin: 0;
  }
</style>
