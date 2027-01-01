<script lang="ts">
  // Data products: what each team offers, who owns it, where to ask, and the tables behind its
  // output ports — with a check of its contracts, run now as you.
  import Symbol from "../components/Symbol.svelte";
  import { ApiError, get, post, type Product, type Report } from "../lib/api";
  import { failing } from "../lib/health";
  import { plural } from "../lib/format";

  let { focus = "" }: { focus?: string } = $props();

  let products = $state<Product[] | null>(null);
  let failure = $state<string | null>(null);
  let verdicts = $state<Record<string, Report[]>>({});
  let checking = $state<string | null>(null);

  get<{ products: Product[] }>("/v1/products")
    .then((r) => {
      products = r.products;
      if (focus) requestAnimationFrame(() => document.getElementById(`product-${focus}`)?.scrollIntoView({ block: "start" }));
    })
    .catch((e) => (failure = e instanceof ApiError ? e.message : String(e)));

  // Check every contract the product's output ports name, as the signed-in user.
  async function check(p: Product) {
    checking = p.id;
    const contracts = [...new Set(p.output_ports.filter((o) => o.contract_version && o.contractId).map((o) => o.contractId!))];
    try {
      const all: Report[] = [];
      for (const contract of contracts) all.push(...(await post<{ reports: Report[] }>("/v1/quality/check", { contract })).reports);
      verdicts[p.id] = all;
    } catch (e) {
      failure = e instanceof ApiError ? e.message : String(e);
    } finally {
      checking = null;
    }
  }

  const verdict = (p: Product, table: string) => verdicts[p.id]?.filter((r) => r.table === table);
</script>

<div class="products">
  <header>
    <h1>Products</h1>
    <p class="muted">What each team offers, who owns it, where to ask — and the tables you can use.</p>
  </header>

  {#if failure}
    <p class="state denied" role="alert"><Symbol name="warning" size={12} />{failure}</p>
  {/if}

  {#if !products}
    <div class="card" aria-busy="true"><span class="skeleton" style="width: 40%"></span><span class="skeleton" style="width: 70%; margin-top: 10px"></span></div>
  {:else if !products.length}
    <section class="card">
      <h2 class="section-title"><Symbol name="catalog" size={12} /> No data products yet</h2>
      <p>Describe them in <a href="https://github.com/bitol-io/open-data-product-standard" rel="noopener">ODPS</a> files and point <span class="mono">quality.products</span> or <span class="mono">BERGLENS_PRODUCTS</span> at them. Each output port names a data contract; its tables show up here.</p>
    </section>
  {:else}
    {#each products as p (p.id)}
      <article class="card product" id={`product-${p.id}`} class:focus={p.id === focus} aria-labelledby={`title-${p.id}`}>
        <div class="head">
          <h2 id={`title-${p.id}`}>{p.name}</h2>
          {#if p.status}<span class="chip" class:active={p.status === "active"}>{p.status}</span>{/if}
          {#if p.domain}<span class="chip">{p.domain}</span>{/if}
          {#if p.version}<span class="chip mono">{p.version}</span>{/if}
          {#if p.alerts}<span class="chip" title="Failing checks are sent to the product's observability channel"><Symbol name="info" size={12} />alerts on</span>{/if}
          <button class="btn check" onclick={() => check(p)} disabled={checking !== null}><Symbol name="check" size={14} />{checking === p.id ? "Checking…" : "Check"}</button>
        </div>
        {#if p.description?.purpose}<p class="purpose">{p.description.purpose}</p>{/if}
        {#if p.description?.limitations}<p class="muted small"><strong>Limitations</strong> {p.description.limitations}</p>{/if}
        {#if p.description?.usage}<p class="muted small"><strong>Usage</strong> {p.description.usage}</p>{/if}

        <p class="people">
          {#if p.owners.length}<span><Symbol name="person" size={12} />{p.owners.join(", ")}</span>{/if}
          {#each p.support as s}
            {#if s.url}<a href={s.url} rel="noopener">{s.channel}</a>{:else}<span>{s.channel}</span>{/if}
          {/each}
        </p>

        <ul class="ports">
          {#each p.output_ports as o}
            <li>
              <div class="port">
                <span class="mono">{o.name}</span>
                {#if o.contractId}
                  {#if o.contract_version}
                    <span class="chip mono"><Symbol name="contract" size={12} />{o.contractId}{o.contract_version ? ` v${o.contract_version}` : ""}</span>
                    {#if o.contract_status === "version-mismatch"}<span class="state restricted"><Symbol name="warning" size={12} />the port names v{o.version}</span>{/if}
                  {:else}
                    <span class="state restricted"><Symbol name="warning" size={12} />contract {o.contractId} not loaded</span>
                  {/if}
                {/if}
                {#if o.description}<span class="muted small">{o.description}</span>{/if}
              </div>
              {#if o.tables.length}
                <ul class="tables">
                  {#each o.tables as t}
                    {@const v = verdict(p, t)}
                    <li>
                      <a class="mono" href={`#/table/${encodeURIComponent(t)}`}><Symbol name="table" size={12} />{t}</a>
                      {#if v?.length}
                        {@const n = v.reduce((a, r) => a + failing(r).length, 0)}
                        {#if n}<span class="state denied"><Symbol name="xmark" size={12} />{plural(n, "blocking failure")}</span>{:else}<span class="state allowed"><Symbol name="check" size={12} />publishable</span>{/if}
                      {/if}
                    </li>
                  {/each}
                </ul>
              {:else if o.contract_version}
                <p class="muted small">No table of this port is visible to you.</p>
              {/if}
            </li>
          {/each}
        </ul>
      </article>
    {/each}
  {/if}
</div>

<style>
  .products {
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
  .product {
    display: grid;
    gap: var(--s2);
  }
  .product.focus {
    box-shadow: var(--shadow), 0 0 0 2px var(--accent);
  }
  .head {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--s2);
  }
  .head h2 {
    font: 600 18px/1.3 var(--display);
    margin: 0 var(--s2) 0 0;
  }
  .head .check {
    margin-left: auto;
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
  .chip.active {
    color: var(--allowed);
    background: var(--allowed-soft);
  }
  p {
    margin: 0;
  }
  .purpose {
    font-size: 15px;
  }
  .small {
    font-size: 12px;
  }
  .people {
    display: flex;
    flex-wrap: wrap;
    gap: var(--s3);
    align-items: center;
    font-size: 13px;
  }
  .people span {
    display: inline-flex;
    gap: 4px;
    align-items: center;
  }
  a {
    color: var(--accent-ink);
    text-decoration: none;
  }
  a:hover {
    text-decoration: underline;
  }
  ul {
    list-style: none;
    margin: 0;
    padding: 0;
  }
  .ports {
    display: grid;
    gap: var(--s3);
    border-top: 0.5px solid var(--separator);
    padding-top: var(--s3);
  }
  .port,
  .tables li {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px 10px;
  }
  .tables {
    display: grid;
    gap: 4px;
    margin: 6px 0 0 var(--s4);
  }
  .tables a {
    display: inline-flex;
    gap: 4px;
    align-items: center;
  }
</style>
