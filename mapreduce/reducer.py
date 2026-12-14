#!/usr/bin/env python3
"""Hadoop Streaming - reducer (aussi utilisé comme combiner : la somme est
associative, ce qui réduit fortement le volume transféré au shuffle).

Entrée : lignes `clé\tvaleur` triées par clé. Sortie : `clé\tsomme`.
"""
import sys


def main():
    current, total = None, 0
    for line in sys.stdin:
        key, _, value = line.rstrip("\n").partition("\t")
        try:
            v = int(value)
        except ValueError:
            continue
        if key == current:
            total += v
        else:
            if current is not None:
                print("%s\t%d" % (current, total))
            current, total = key, v
    if current is not None:
        print("%s\t%d" % (current, total))


if __name__ == "__main__":
    main()
