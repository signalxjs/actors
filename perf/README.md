# perf — the performance and deployment rig

**Nothing in here is an example.** It is the harness the repo measures
itself with: a real multi-host deployment, driven by a real load generator, so
that claims about throughput, locality and failover are backed by something
other than a diagram.

If you are looking for code to copy, go to [`examples/`](../examples/)
instead. The rig optimises for the opposite things an example does — knobs
over defaults, instrumentation over clarity, and behaviour that can be
broken on purpose.

| | |
|---|---|
| [`aks/`](aks/) | The Kubernetes rig: the Helm chart, the runbook, the load generators, the workflow engine, the local rigs (`wf-fleet.mjs`, `ws-dev.mjs`, `wf-dev.mjs`) and the env-gated deployment suite |
| [`app/`](app/) | The app the recorded `infra/*` numbers were measured on, with its own chart |

## Where the numbers go

`benchmarks/BASELINES.md` records what was measured, and its tier legend
exists so a modelled figure is never quoted as a measured one. The **Tier 3**
figures come from an Azure (AKS) environment that was retired in December
2026: they are history, not something this tree can reproduce. The
`sockets/*` and `workflow/*` scenarios still run against any cluster with the
chart installed (`pnpm bench:ws`, `pnpm bench:wf`), and `pnpm bench:wf-local`
needs only a local Redis.

Two rules the rig is built around, both learned the hard way:

- **A shared runner cannot judge a timing.** Tier 3 is not run in CI for that
  reason.
- **The code is public, a deployment is not.** Registry, hostname and cluster
  names have no defaults anywhere in this tree.
- **Two charts, one set of lessons.** `aks/deploy/chart` and
  `app/deploy/chart` were hand-copied from one another and drift (#59).
  `aks/__tests__/chart-equivalence.test.ts` renders both with `helm
  template` and asserts the hardening outcomes agree — probes, a
  PodDisruptionBudget on the hosts, a node spread of some kind, resource
  requests and limits, a grace period that covers the drain. It runs
  wherever `helm` is on PATH — the CI matrix has one, and
  `.github/workflows/charts.yml` runs it ahead of the cluster on a chart
  change — and skips, saying why, where there is none.
