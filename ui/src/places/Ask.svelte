<script lang="ts">
  // A question: one box. A metric in plain words — "total_revenue by region where customers.segment = 'SMB'"
  // — or SQL. You get the answer, the SQL that ran, the tables read and the policy that applied.
  import Symbol from "../components/Symbol.svelte";
  import DataTable from "../components/DataTable.svelte";
  import Bars from "../components/Bars.svelte";
  import Provenance from "../components/Provenance.svelte";
  import { ApiError, get, post, type Answer, type MetricInfo, type VerifiedQuery } from "../lib/api";
  import { findVerified, isSql, parse, suggest, suggestVerified, type Suggestion } from "../lib/ask";
  import { plural } from "../lib/format";

  let { initial = "", onasked = (_q: string) => {} }: { initial?: string; onasked?: (q: string) => void } = $props();

  let text = $state("");
  let metrics = $state<MetricInfo[]>([]);
  let verified = $state<VerifiedQuery[]>([]);
  let suggestions = $state<Suggestion[]>([]);
  let active = $state(-1);
  let open = $state(false);
  let busy = $state(false);
  let answer = $state<Answer | null>(null);
  let failure = $state<{ title: string; message: string; reference?: string } | null>(null);
  let input: HTMLInputElement;

  // Verified questions first (onboarding ones before the rest), then one example per metric.
  const examples = $derived.by(() => {
    const checked = [...verified]
      .sort((a, b) => Number(!!b.use_as_onboarding_question) - Number(!!a.use_as_onboarding_question))
      .slice(0, 3)
      .map((v) => ({ text: v.question, verified: true }));
    const plain = metrics
      .slice(0, 5 - checked.length)
      .map((m) => ({ text: m.name.split(".").pop() + (m.dimensions.length ? ` by ${m.dimensions[0]!.split(".").pop()}` : ""), verified: false }));
    return [...checked, ...plain];
  });

  // A shared link asks before the page has the metric list: every question waits for it.
  const loaded: Promise<MetricInfo[]> = get<{ metrics: MetricInfo[]; verified_queries?: VerifiedQuery[] }>("/v1/metrics")
    .then((r) => {
      verified = r.verified_queries ?? [];
      return (metrics = r.metrics);
    })
    .catch(() => (metrics = []));

  $effect(() => {
    if (initial && initial !== text) {
      text = initial;
      ask();
    }
  });

  function refresh() {
    suggestions = [...suggestVerified(text, verified), ...suggest(text, metrics)];
    active = -1;
    open = suggestions.length > 0;
  }

  function pick(s: Suggestion) {
    if (s.kind === "verified") {
      text = s.value;
      open = false;
      ask();
      return;
    }
    text = s.value + " ";
    open = false;
    input.focus();
    refresh();
  }

  function keydown(e: KeyboardEvent) {
    if (!open) return;
    if (e.key === "ArrowDown") {
      active = (active + 1) % suggestions.length;
      e.preventDefault();
    } else if (e.key === "ArrowUp") {
      active = (active - 1 + suggestions.length) % suggestions.length;
      e.preventDefault();
    } else if ((e.key === "Tab" || e.key === "Enter") && active >= 0) {
      pick(suggestions[active]!);
      e.preventDefault();
    } else if (e.key === "Escape") open = false;
  }

  async function ask(e?: Event) {
    e?.preventDefault();
    const q = text.trim();
    if (!q || busy) return;
    open = false;
    busy = true;
    failure = null;
    onasked(q);
    try {
      await loaded;
      // A verified question runs exactly the query its owner checked, also when it begins like SQL
      // ("Show revenue by region").
      const v = findVerified(q, verified);
      const sql = !v && isSql(q);
      answer = sql
        ? await post<Answer>("/v1/query", { sql: q })
        : await post<Answer>("/v1/metrics/query", v ? { model: v.model, ...v.query } : parse(q, metrics));
      // The server returns the statement that ran (a query with AGG() expands); else show the input.
      if (sql) answer.sql = answer.sql ?? q;
    } catch (err) {
      answer = null;
      failure =
        err instanceof ApiError
          ? { title: err.title ?? "The question could not be answered", message: err.message, reference: err.reference }
          : { title: "Check the question", message: (err as Error).message };
    } finally {
      busy = false;
    }
  }

  function example(q: string) {
    text = q;
    ask();
  }
</script>

<div class="ask">
  <header>
    <h1>Ask the lake</h1>
    <p class="muted">Name a metric, group it, filter it — or write SQL. Every answer runs as you, under the catalog's restrictions.</p>
  </header>

  <form class="box" class:busy onsubmit={ask} role="search">
    <Symbol name="lens" size={20} />
    <label for="question" class="sr-only">Question</label>
    <input
      id="question"
      bind:this={input}
      bind:value={text}
      oninput={refresh}
      onfocus={refresh}
      onblur={() => setTimeout(() => (open = false), 120)}
      onkeydown={keydown}
      type="text"
      autocomplete="off"
      spellcheck="false"
      role="combobox"
      aria-expanded={open}
      aria-controls="suggestions"
      aria-autocomplete="list"
      aria-activedescendant={active >= 0 ? `suggestion-${active}` : undefined}
      placeholder="total_revenue by region where customers.segment = 'SMB'"
    />
    <button class="btn primary large" type="submit" disabled={!text.trim() || busy}>{busy ? "Asking…" : "Ask"}</button>
    {#if open}
      <ul id="suggestions" role="listbox" class="suggest glass">
        {#each suggestions as s, i}
          <li id={`suggestion-${i}`} role="option" aria-selected={i === active} onmousedown={(e) => (e.preventDefault(), pick(s))}>
            <Symbol name={s.kind === "verified" ? "shield-check" : s.kind === "metric" ? "metric" : "folder"} size={14} />
            <span class="mono">{s.label}</span>
            {#if s.note}<span class="muted note">{s.note}</span>{/if}
          </li>
        {/each}
      </ul>
    {/if}
  </form>

  {#if !answer && !failure && !busy}
    {#if examples.length}
      <div class="examples" aria-label="Examples">
        {#each examples as q}
          <button class="btn" class:checked={q.verified} type="button" onclick={() => example(q.text)} title={q.verified ? "A verified question: its answer is the one an owner checked" : undefined}>
            {#if q.verified}<Symbol name="shield-check" size={14} />{/if}{q.text}
          </button>
        {/each}
      </div>
    {/if}
    <p class="hint muted">
      <kbd>↑</kbd> <kbd>↓</kbd> to pick a suggestion, <kbd>Tab</kbd> to complete. Write <span class="mono">select …</span> for SQL over
      <span class="mono">namespace.table</span>.
    </p>
  {/if}

  {#if busy}
    <section class="card result" aria-busy="true"><span class="skeleton" style="width: 40%"></span><span class="skeleton" style="width: 70%; margin-top: 10px"></span></section>
  {/if}

  {#if failure}
    <section class="card result failure" role="alert">
      <p class="state denied"><Symbol name="warning" size={12} />{failure.title}</p>
      <p>{failure.message}</p>
      {#if failure.reference}<p class="muted small">Reference <span class="mono">{failure.reference}</span></p>{/if}
    </section>
  {/if}

  {#if answer && !busy}
    <section class="card result" aria-labelledby="answer-title">
      <div class="answer-head">
        <h2 id="answer-title" class="section-title">Answer</h2>
        <span class="muted">{plural(answer.provenance.rows, "row")}{answer.provenance.truncated ? " (truncated)" : ""} · {answer.provenance.elapsed_ms} ms</span>
      </div>
      {#if answer.verified}
        <p class="verified state allowed">
          <Symbol name="shield-check" size={12} />Verified answer to “{answer.verified.question}”{answer.verified.verified_by ? ` · by ${answer.verified.verified_by}` : ""}{answer.verified.verified_at ? ` · ${answer.verified.verified_at.slice(0, 10)}` : ""}
        </p>
      {/if}
      {#if answer.rows.length}
        <DataTable columns={answer.columns} rows={answer.rows} caption="Answer" />
        <Bars columns={answer.columns} rows={answer.rows} />
      {:else}
        <p class="muted">No rows.</p>
      {/if}
      {#each answer.notes ?? [] as note}<p class="state restricted"><Symbol name="info" size={12} />{note}</p>{/each}
    </section>
    <Provenance provenance={answer.provenance} sql={answer.sql} />
  {/if}
</div>

<style>
  .ask {
    max-width: 980px;
    margin: 0 auto;
  }
  header h1 {
    font: 700 28px/1.2 var(--display);
    letter-spacing: -0.02em;
    margin: var(--s4) 0 var(--s2);
  }
  header p {
    margin: 0 0 var(--s5);
    font-size: 14px;
  }
  .box {
    position: relative;
    display: flex;
    align-items: center;
    gap: var(--s3);
    padding: 6px 6px 6px var(--s4);
    background: var(--surface);
    border-radius: var(--r-xl);
    box-shadow: var(--shadow);
    border: 0.5px solid var(--separator);
    color: var(--muted);
  }
  .box:focus-within {
    border-color: var(--accent);
    box-shadow: var(--shadow), 0 0 0 3px var(--accent-soft);
  }
  .box input {
    flex: 1;
    border: 0;
    background: transparent;
    font-size: 16px;
    padding: 10px 0;
    color: var(--text);
  }
  .box input:focus {
    outline: none;
  }
  .suggest {
    position: absolute;
    top: calc(100% + 6px);
    left: 0;
    right: 0;
    margin: 0;
    padding: 6px;
    list-style: none;
    border-radius: var(--r-lg);
    box-shadow: var(--shadow-sheet);
    z-index: 10;
    max-height: 320px;
    overflow: auto;
  }
  .suggest li {
    display: flex;
    align-items: center;
    gap: var(--s2);
    padding: 8px 10px;
    border-radius: var(--r-sm);
    color: var(--text);
    cursor: default;
  }
  .suggest li[aria-selected="true"],
  .suggest li:hover {
    background: var(--accent-soft);
  }
  .note {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .examples .checked {
    color: var(--allowed);
    border-color: color-mix(in srgb, var(--allowed) 35%, transparent);
  }
  .verified {
    margin: 0 0 var(--s3);
  }
  .examples {
    display: flex;
    flex-wrap: wrap;
    gap: var(--s2);
    margin-top: var(--s4);
  }
  .hint {
    margin-top: var(--s4);
    font-size: 12px;
  }
  kbd {
    font: 11px var(--mono);
    padding: 1px 5px;
    border-radius: 4px;
    background: var(--fill);
  }
  .result {
    margin-top: var(--s5);
  }
  .answer-head {
    display: flex;
    justify-content: space-between;
    align-items: baseline;
  }
  .failure p {
    margin: 0 0 var(--s2);
  }
  .small {
    font-size: 12px;
  }
</style>
