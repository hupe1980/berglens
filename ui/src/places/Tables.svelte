<script lang="ts">
  import Symbol from "../components/Symbol.svelte";
  import { ApiError, get, type TableEntry } from "../lib/api";

  let tables = $state<TableEntry[] | null>(null);
  let failure = $state<string | null>(null);
  let filter = $state("");
  const full = (t: TableEntry) => `${t.namespace.join(".")}.${t.name}`;
  const shown = $derived((tables ?? []).filter((t) => full(t).toLowerCase().includes(filter.trim().toLowerCase())));
  const groups = $derived(
    shown.reduce<Record<string, TableEntry[]>>((g, t) => {
      (g[t.namespace.join(".")] ??= []).push(t);
      return g;
    }, {}),
  );

  $effect(() => {
    get<{ tables: TableEntry[] }>("/v1/tables")
      .then((r) => (tables = r.tables))
      .catch((e) => (failure = e instanceof ApiError ? e.message : String(e)));
  });
</script>

<div class="tables">
  <header>
    <h1>Tables</h1>
    <p class="muted">Everything the catalog lets you see. <Symbol name="lock" size={12} /> marks tables the catalog restricts for you.</p>
    <label for="filter" class="sr-only">Filter tables</label>
    <input id="filter" type="search" placeholder="Filter" bind:value={filter} />
  </header>

  {#if failure}
    <p class="state denied" role="alert"><Symbol name="warning" size={12} />{failure}</p>
  {:else if tables === null}
    <div class="card"><span class="skeleton" style="width: 50%"></span><span class="skeleton" style="width: 35%; margin-top: 10px"></span></div>
  {:else if !shown.length}
    <p class="muted">No tables{filter ? " match" : " are visible to you"}.</p>
  {:else}
    {#each Object.entries(groups) as [ns, list]}
      <section class="card" aria-label={ns}>
        <h2 class="section-title"><Symbol name="folder" size={12} /> {ns}</h2>
        <ul>
          {#each list as t}
            <li>
              <a href={`#/table/${encodeURIComponent(full(t))}`}>
                <Symbol name="table" size={16} /><span class="mono">{t.name}</span>
              </a>
              {#if t.restricted === true}<span class="state restricted"><Symbol name="lock" size={12} />restricted for you</span>{/if}
              {#if t.restricted === null}<span class="state denied"><Symbol name="warning" size={12} />could not load</span>{/if}
            </li>
          {/each}
        </ul>
      </section>
    {/each}
  {/if}
</div>

<style>
  .tables {
    max-width: 980px;
    margin: 0 auto;
    display: grid;
    gap: var(--s4);
  }
  h1 {
    font: 700 28px/1.2 var(--display);
    letter-spacing: -0.02em;
    margin: var(--s4) 0 var(--s2);
  }
  header p {
    margin: 0 0 var(--s3);
  }
  header input {
    width: min(360px, 100%);
  }
  .section-title {
    display: flex;
    gap: 6px;
    align-items: center;
  }
  ul {
    list-style: none;
    margin: 0;
    padding: 0;
  }
  li {
    display: flex;
    align-items: center;
    gap: var(--s3);
    padding: 6px 0;
    border-top: 0.5px solid var(--separator);
  }
  li:first-child {
    border-top: 0;
  }
  a {
    display: inline-flex;
    gap: var(--s2);
    align-items: center;
    color: var(--accent-ink);
    text-decoration: none;
  }
  a:hover span {
    text-decoration: underline;
  }
</style>
