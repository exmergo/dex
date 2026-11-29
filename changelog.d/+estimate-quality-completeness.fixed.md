**A build estimate that leaves work out is no longer labelled `exact`.** On a
cold BigQuery dev target some nodes cannot be dry-run, and a `--verify` phase
can fail to price before the build creates what it reads. The total was then a
floor, yet `cost.estimate_quality` still read `exact`. Those gaps are now named
in `cost.unpriced` as `build_nodes` and `verification`, beside the Elementary
codes. `estimate_quality` follows the list on the ask, on every refusal, on the
finished build and on the library's `Result.cost`: `approximate` for a partial
total, `unknown` for a total of zero, and `exact` only when nothing was left out.
A build whose estimate leaves out only Elementary work now reads `approximate`
too, since `cost.unpriced` already called that estimate a floor. The warnings
naming the unpriced nodes and phases, the spending gates and settlement are
unchanged.
