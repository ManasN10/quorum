# Results

Measured results only. The tables are copied from `results/` by `make report`, and `make release-check` fails if they differ.

## Acceptance

ACCEPTANCE

## Simulator

`make sim SEEDS=100000`, saved in `results/sim.json`

<!-- sim -->
<!-- /sim -->

## Planted bugs

`make mutants`, saved in `results/mutants.csv`

<!-- mutants -->
<!-- /mutants -->

## Chaos on real containers

`make chaos MIN=60`, saved in `results/chaos.json`

<!-- chaos -->
<!-- /chaos -->

## Failover and throughput

`make bench`, saved in `results/bench.json`. Failover is the longest time between two confirmed writes of one client around a `docker kill` of the leader. Throughput clients send their next request when the last one is answered; values are 100 bytes.

<!-- numbers -->
<!-- /numbers -->
