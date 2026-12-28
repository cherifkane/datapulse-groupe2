#!/usr/bin/env bash
# Vérifie que les images existent dans le registre et affiche leurs architectures.
images=(
  "apache/hadoop:3.4.1"
  "apache/kafka:3.9.0"
  "obsidiandynamics/kafdrop:4.1.0"
)
for i in "${images[@]}"; do
  if out=$(docker manifest inspect "$i" 2>/dev/null); then
    arch=$(echo "$out" | grep -o '"architecture": *"[a-z0-9]*"' | sort -u | tr '\n' ' ')
    echo "OK      $i   $arch"
  else
    echo "ABSENT  $i"
  fi
done