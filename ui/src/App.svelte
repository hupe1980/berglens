<script lang="ts">
  // The shell: a glass sidebar with the places, a toolbar saying who you are, and the place itself.
  // Routes live in the hash (#/ask?q=…, #/tables, #/products?id=…, #/health, #/table/<namespace.table>) so a question is a link.
  import Symbol from "./components/Symbol.svelte";
  import Ask from "./places/Ask.svelte";
  import Tables from "./places/Tables.svelte";
  import Table from "./places/Table.svelte";
  import Health from "./places/Health.svelte";
  import Products from "./places/Products.svelte";
  import { whenUnauthorized } from "./lib/api";
  import { credential, forget, remember } from "./lib/session";

  type Route = { place: "ask"; q: string } | { place: "tables" } | { place: "health" } | { place: "products"; focus: string } | { place: "table"; name: string };

  function parseHash(h: string): Route {
    if (h.startsWith("#/table/")) return { place: "table", name: decodeURIComponent(h.slice(8)) };
    if (h.startsWith("#/tables")) return { place: "tables" };
    if (h.startsWith("#/health")) return { place: "health" };
    if (h.startsWith("#/products")) return { place: "products", focus: new URLSearchParams(h.split("?")[1] ?? "").get("id") ?? "" };
    const q = new URLSearchParams(h.split("?")[1] ?? "").get("q") ?? "";
    return { place: "ask", q };
  }

  let route = $state<Route>(parseHash(location.hash));
  let signedIn = $state(Boolean(credential()));
  let sheet = $state(false);
  let needsToken = $state(false);
  let token = $state("");

  $effect(() => {
    const on = () => (route = parseHash(location.hash));
    window.addEventListener("hashchange", on);
    return () => window.removeEventListener("hashchange", on);
  });

  whenUnauthorized(() => {
    signedIn = false;
    needsToken = true;
    sheet = true;
  });

  function signIn(e: Event) {
    e.preventDefault();
    if (!token.trim()) return;
    remember(token);
    token = "";
    signedIn = true;
    needsToken = false;
    sheet = false;
    reload();
  }

  function signOut() {
    forget();
    signedIn = false;
    sheet = false;
    reload();
  }

  /** Mount the place anew: whoever is signed in now sees only what the server answers them. */
  function reload() {
    route = parseHash(location.hash);
  }

  function asked(q: string) {
    const hash = `#/ask?q=${encodeURIComponent(q)}`;
    if (location.hash !== hash) history.replaceState(null, "", hash);
  }

  const places = [
    { id: "ask", label: "Ask", icon: "ask", href: "#/ask" },
    { id: "tables", label: "Tables", icon: "table", href: "#/tables" },
    { id: "products", label: "Products", icon: "catalog", href: "#/products" },
    { id: "health", label: "Health", icon: "shield-check", href: "#/health" },
  ] as const;
  const current = $derived(route.place === "table" ? "tables" : route.place);
</script>

<div class="shell">
  <aside class="sidebar glass">
    <a class="brand" href="#/ask"><Symbol name="lens" size={18} /><span>berglens</span></a>
    <nav aria-label="Places">
      <ul>
        {#each places as p}
          <li>
            <a href={p.href} class:on={current === p.id} aria-current={current === p.id ? "page" : undefined}><Symbol name={p.icon} size={16} /><span>{p.label}</span></a>
          </li>
        {/each}
      </ul>
    </nav>
    <p class="foot muted">Read-only. Every answer runs as you, under the catalog's restrictions.</p>
  </aside>

  <div class="main">
    <header class="toolbar glass">
      <h2 class="where">{route.place === "table" ? route.name : route.place === "tables" ? "Tables" : route.place === "health" ? "Health" : route.place === "products" ? "Products" : "Ask"}</h2>
      <button class="btn plain" onclick={() => (sheet = !sheet)} aria-expanded={sheet} aria-controls="token-sheet">
        <Symbol name={signedIn ? "person" : "key"} size={15} />{signedIn ? "Signed in" : "Token"}
      </button>
    </header>

    {#if sheet}
      <form id="token-sheet" class="sheet card" onsubmit={signIn}>
        {#if needsToken}<p class="state restricted"><Symbol name="key" size={12} />The catalog needs to know who you are.</p>{/if}
        <label for="token">Your token — for the catalog, or your SSO token when berglens exchanges it</label>
        <div class="row">
          <input id="token" type="password" autocomplete="off" spellcheck="false" bind:value={token} placeholder="eyJhbGciOi…" />
          <button class="btn primary" type="submit" disabled={!token.trim()}>Sign in</button>
          {#if signedIn}<button class="btn" type="button" onclick={signOut}><Symbol name="signout" size={14} />Sign out</button>{/if}
        </div>
        <p class="muted small">Kept in this tab only and sent as an <span class="mono">Authorization</span> header — never in a URL or cookie.</p>
      </form>
    {/if}

    <main>
      {#key route}
        {#if route.place === "ask"}
          <Ask initial={route.q} onasked={asked} />
        {:else if route.place === "tables"}
          <Tables />
        {:else if route.place === "health"}
          <Health />
        {:else if route.place === "products"}
          <Products focus={route.focus} />
        {:else}
          <Table name={route.name} />
        {/if}
      {/key}
    </main>
  </div>
</div>

<style>
  .shell {
    display: grid;
    grid-template-columns: 220px 1fr;
    height: 100%;
  }
  .sidebar {
    display: flex;
    flex-direction: column;
    gap: var(--s4);
    padding: var(--s4) var(--s3);
    border-right: 0.5px solid var(--separator);
  }
  .brand {
    display: flex;
    gap: var(--s2);
    align-items: center;
    padding: 0 var(--s2);
    font: 600 15px/1 var(--display);
    color: var(--text);
    text-decoration: none;
  }
  nav ul {
    list-style: none;
    margin: 0;
    padding: 0;
    display: grid;
    gap: 2px;
  }
  nav a {
    display: flex;
    gap: var(--s2);
    align-items: center;
    padding: 7px var(--s2);
    border-radius: var(--r-sm);
    color: var(--text);
    text-decoration: none;
  }
  nav a:hover {
    background: var(--fill);
  }
  nav a.on {
    background: var(--accent-soft);
    color: var(--accent-ink);
  }
  .foot {
    margin-top: auto;
    padding: 0 var(--s2);
    font-size: 11px;
  }
  .main {
    display: flex;
    flex-direction: column;
    min-width: 0;
    height: 100%;
  }
  .toolbar {
    display: flex;
    align-items: center;
    gap: var(--s3);
    height: 52px;
    padding: 0 var(--s5);
    border-bottom: 0.5px solid var(--separator);
  }
  .where {
    font: 600 14px/1 var(--display);
    margin: 0 auto 0 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .sheet {
    margin: var(--s3) var(--s5) 0;
    display: grid;
    gap: var(--s2);
  }
  .sheet .row {
    display: flex;
    gap: var(--s2);
  }
  .sheet input {
    flex: 1;
  }
  .small {
    font-size: 12px;
  }
  main {
    flex: 1;
    overflow: auto;
    padding: var(--s4) var(--s6) var(--s6);
  }
  @media (max-width: 720px) {
    .shell {
      grid-template-columns: 1fr;
      grid-template-rows: auto 1fr;
    }
    .sidebar {
      flex-direction: row;
      align-items: center;
      border-right: 0;
      border-bottom: 0.5px solid var(--separator);
      padding: var(--s2) var(--s3);
    }
    nav ul {
      grid-auto-flow: column;
    }
    .foot {
      display: none;
    }
    main {
      padding: var(--s3);
    }
  }
</style>
