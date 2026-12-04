# mrwolf dashboard

The `mrwolf watch` web UI: an Angular 18 single-page app with Apache ECharts
(line charts with tooltips, zoom and pan). It talks to the JSON API the host serves
(`../src/web.rs`) — same origin, no CORS, fully offline once built (ECharts is
bundled; nothing is fetched from a CDN).

## Layout

- `src/app/app.component.*` — the shell: header, target sidebar, stat cards, GC log,
  command console, attach modal. Polls `/api/overview` every second.
- `src/app/chart.component.ts` — one live ECharts line chart (5-minute rolling window,
  inside + slider zoom).
- `src/app/api.service.ts`, `src/app/models.ts` — the API client and its types; keep
  them in sync with `../src/web.rs` and `../src/watch/exec.rs`.

## Building

The compiled bundle is what the Rust binary embeds
(`include_bytes!` in `../src/web.rs`, output goes to `../src/web/app/`):

```sh
npm install        # first time
npm run build      # production build → ../src/web/app/
npm run watch      # rebuild on change (development config, with source maps)
```

Rebuild after every UI change — `cargo build` only embeds what is on disk. The bundle
is committed so contributors without Node can still build and run mrwolf.
