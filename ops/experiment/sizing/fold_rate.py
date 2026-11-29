"""How fast one fold moves zones, and how long a contraction lasts.

A fold moves the zones of a cold vnode to its sibling. Two ways to do it:

  lots   until 2026-11-29: zones flip in lots sized for a 40 ms pause of
         their writes; each lot costs four durable commits and per-zone
         bookkeeping.
  units  UNIT-1: an address prefix of bounded content is copied while it is
         written, frozen once and installed in one commit
         (docs/design/cold-fold-by-unit.md).

The model is a sum of measured costs, not a simulation of the protocol:

    seconds per zone = CPU per zone + commits per piece * sync / zones per piece

    python3 ops/experiment/sizing/fold_rate.py

Measured (2026-11-29): the CPU per zone of both ways (BenchmarkFoldCost), the
local rate of a fold with lots (1, 2, 4 and 8 in flight) and with units, the
AWS rate of a fold with lots (300 to 500 zones/s) and its write p50 (8 ms).
Fitted: the durable commit on EBS (6 ms) and how much slower a zone's CPU
work is on a machine where six vnodes fold at once (2 times).
Projected: units on AWS. No AWS run has used them yet.
"""
import argparse
from dataclasses import dataclass
import random
from statistics import mean

from contraction import contract, grown_fleet

US = 1e-6


@dataclass
class Way:
    source: float   # CPU of the source per zone, µs
    target: float   # CPU of the survivor per zone, µs
    frozen: float   # of which while the piece has no writer, µs per zone
    commits: int    # durable commits per piece, both sides
    held: int       # of which while the piece has no writer
    goal: float     # the pause of writes a piece is sized for, s


# BenchmarkFoldCost: source 161 and target 206 µs per zone; the local end to
# end run adds about 100 µs a side for the wire, the log merges and the GC.
LOTS = Way(source=261, target=306, frozen=270, commits=4, held=2, goal=.040)
# BenchmarkFoldCost: the source reads and seals for 32 µs per zone and drops
# what it ceded for 46 µs, the survivor installs for 55 µs; the local run adds
# about 60 µs and 80 µs for the wire, the log merges and the GC. While a unit
# is frozen the source lists it again (12 µs) and the survivor installs it.
# About ten commits a unit: carve, admission (four), freeze, seal, install,
# complete, and the collection behind.
UNITS = Way(source=138, target=133, frozen=67, commits=10, held=3, goal=.100)


@dataclass
class Place:
    sync: float     # one durable commit, s
    slow: float     # CPU slowdown against the bench machine
    cores: float    # cores a side can give the fold


LOCAL = Place(sync=.0003, slow=1, cores=.8)   # two nodes on two cores, a fifth to GC and merges
AWS = Place(sync=.006, slow=2, cores=1)


def pause(way, place, zones):
    """How long a piece of this many zones has no writer."""
    return way.held*place.sync + zones*way.frozen*US*place.slow


def piece(way, place):
    """Zones per piece: it doubles from 16 while the pause is under half the
    goal, as adaptiveUnit does, up to 2048."""
    zones = 16
    while zones < 2048 and pause(way, place, zones) < way.goal/2:
        zones *= 2
    return zones


def rate(way, place, flight=1):
    """Zones per second of one fold with this many pieces in flight."""
    zones = piece(way, place)
    busy = (way.source + way.target)*US*place.slow + way.commits*place.sync/zones
    side = max(way.source, way.target)*US*place.slow
    return min(flight/busy, place.cores/side)


def contraction(rate, cool=125, seeds=40, policy='emptier'):
    """Seconds a grown fleet takes to contract: each round waits one cool
    window, then lasts as long as its largest fold."""
    spans = []
    for seed in range(seeds):
        _, history = contract(grown_fleet(random.Random(seed)), policy)
        spans.append(sum(cool + line['largest']/rate for line in history))
    return mean(spans)


def main():
    argparse.ArgumentParser(description=__doc__.splitlines()[0]).parse_args()
    print('where way   flight zones/piece pause_ms zones/s')
    for where, place in (('local', LOCAL), ('aws', AWS)):
        for name, way in (('lots', LOTS), ('units', UNITS)):
            for flight in (1, 2, 4):
                zones = piece(way, place)
                print(f'{where:5s} {name:5s} {flight:6d} {zones:11d} {pause(way, place, zones)*1e3:8.0f} {rate(way, place, flight):7.0f}')
    print('\ncontraction of the AWS fleet (198 vnodes, 4 M items), minutes')
    for name, way, flight in (('lots', LOTS, 1), ('units', UNITS, 2)):
        r = rate(way, AWS, flight)
        print(f'{name:5s} flight {flight}: {r:5.0f} zones/s per fold, {contraction(r)/60:5.1f} min')
    print(f'floor of the cool windows alone: {contraction(float("inf"))/60:5.1f} min')


if __name__ == '__main__':
    main()
