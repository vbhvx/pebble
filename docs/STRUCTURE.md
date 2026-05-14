# Pebble: application structure record

Applies `Ideas/Docs/App_Structure_Standard.md` to module 27 of programme P7. The archetype is
**D (engine / library)**: Pebble is a cluster of node processes that you use through a client
library, a CLI and a live dashboard. There are no user accounts, so the standard's identity and
account sections do not apply; the reason is given for each one.

Status words: **Build** (implemented), **Adapt** (implemented in a different or reduced form, which
is described), **N/A** (absent on purpose).

| Section | Status | Notes or reason |
|---|---|---|
| 1 Landing | Adapt | README-first, plus a small static site. `web/index.html` (served at `/` by `pebble-dashboard`): what Pebble is, the guarantees with links to the tests and drills that prove them, the consistency model stated plainly, measured numbers, and CTAs "Open the dashboard" (primary) and "Read the docs" (secondary). No logos, testimonials or user counts. |
| 2 Explore | Adapt (dashboard) | There is no in-browser simulation: a distributed store's behaviour comes from real processes, sockets and disks. The explore surface is the live dashboard against a local cluster (`npm run demo` starts one), plus the recorded drill results on the landing and benchmarks pages for readers who do not run anything. |
| 2 Pricing | N/A | Free, open learning project. Nothing is sold. |
| 2 About | Adapt | Landing footer and README "Status": who built it, why, inspiration credits (Dynamo paper, Cassandra, LevelDB), and that it is not for production. No separate page; it would repeat the README. |
| 2 Contact | Adapt | Repository issues once the repo is public. No form, so no spam surface. |
| 2 Documentation | Build | `README.md` (quick start, design, consistency model, results, limits, what I got wrong), `docs/BLUEPRINT.md` (design), and `web/docs.html` (the same material as a page, generated from the README). |
| 3 Sign up / Log in | N/A | No accounts. A key-value store on localhost has clients, not users. |
| 4 Email verification | N/A | No accounts or email. |
| 4 OTP | N/A | No accounts or sensitive actions tied to a person. |
| 4 OAuth | N/A | No third-party identity is needed. |
| 4 Password recovery | N/A | No passwords. Auth and TLS between clients and nodes are out of scope (README limits). |
| 5 Onboarding | N/A | Replaced by the README quick start and `npm run demo`, which starts a three-node cluster with sample keys. |
| 6 Main workspace | Adapt (dashboard + CLI) | `web/dashboard.html` served by `pebble-dashboard` is the workspace in a browser (ring, node health, storage, key locator); `pebble` is the workspace in a terminal. |
| 7 Dashboard | Build | `/dashboard`: per-node health, ring epoch and phase, storage stats, hints pending, request rates and latencies, refreshed every second. |
| 7 Explore / Discover | N/A | Nothing to browse; the key locator covers "where does this key live". |
| 7 Products / Services | N/A | Not a catalogue product. |
| 7 Projects / Workspace | N/A | One cluster per config file is the only object. |
| 7 Analytics / Reports | Adapt (benchmarks) | `web/benchmarks.html`, `bench/results/*` and the README results: ops/s and p50/p99 for get and put by client count and replication setting, and every drill result, with machine and method stated. |
| 7 Notifications | N/A | No users to notify. Node events go to each node's log. |
| 7 Messages / Inbox | N/A | Users do not communicate. |
| 7 User profile | N/A | No users. |
| 8 Settings | Adapt | `cluster.json` and node flags (`pebble-node --help`); R, W and mode can be set per request. |
| 8 Billing | N/A | Nothing is charged. |
| 8 Subscription | N/A | Nothing is charged. |
| 8 Security settings | N/A | No accounts. Network exposure is the security setting: everything binds to 127.0.0.1, and there is no auth or TLS (documented). |
| 8 Help and support | Adapt | README "Known limits", `pebble help`, and issues. |
| 9 Logout | N/A | No sessions. |
| 9 Deactivation | N/A | No accounts. |
| 9 Deletion | N/A | No personal data. Stopping the cluster and deleting its data directories removes everything. |

## Archetype D routes

| Route | Status |
|---|---|
| `/` | Landing (Adapt: README-first, small static site) |
| `/docs` | Build: `web/docs.html`, generated from `README.md` |
| `/dashboard` | Build: live, served by `pebble-dashboard` with `/api/status` and `/api/locate` |
| `/benchmarks` | Build: `web/benchmarks.html`, generated from `bench/results/` |
| `/playground` | Adapt: the dashboard against a local cluster replaces it (see "2 Explore") |
| `/about` | Adapt: landing footer and README |

## Quality gates (standard §8) as they apply

- **E2E flows:** the browser flows are landing → docs and benchmarks, and the dashboard against a
  running cluster (status refreshes, a node killed shows as down, the key locator answers).
  `scripts/screenshots.mjs` (Playwright) covers them. The account flows in §8.1 are N/A.
- **Security checklist:** N/A for accounts. What does apply: frame size limits (fuzz tested),
  localhost binding, no secrets in the repo, zero runtime dependencies.
- **Honesty:** the landing page and README credit the inspirations, state the consistency model with
  the checker that tests it and the mode it does not hold in, and publish the setup beside every number.
