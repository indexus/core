#!/usr/bin/env bash
# Lignes du cœur du nœud : les paquets de ce module liés dans le binaire
# cmd/node, fichiers hors tests. Le banc, les outils, les scripts et les tests
# n'y sont pas, puisque le nœud ne les lie pas.
#
#   bash .agents/skills/indexus-audit/scripts/node-lines.sh [racine de core]
#
# Deux colonnes : lignes du fichier, puis lignes de code (ni vides, ni
# commentaires). Le script ne modifie rien ; il lui faut go et awk.
set -euo pipefail
cd "${1:-$(cd "$(dirname "$0")/../../../.." && pwd)}"
module=$(go list -m)

go list -deps -f '{{if not .Standard}}{{.ImportPath}} {{.Dir}} {{join .GoFiles " "}}{{end}}' ./cmd/node |
  while read -r package dir files; do
    [[ "$package" == "$module"* ]] || continue
    (cd "$dir" && cat $files) | awk -v name="${package#"$module"/}" '
      { lines++ }
      {
        line = $0
        if (block) { if (!sub(/^.*\*\//, "", line)) next; block = 0 }
        while (match(line, /\/\*.*\*\//)) line = substr(line, 1, RSTART - 1) substr(line, RSTART + RLENGTH)
        if (match(line, /\/\*/)) { line = substr(line, 1, RSTART - 1); block = 1 }
        sub(/^[ \t]*\/\/.*$/, "", line)
        if (line ~ /[^ \t]/) code++
      }
      END { printf "%7d %7d  %s\n", lines, code, name }'
  done | sort -k3 | awk '
    BEGIN { printf "%7s %7s  %s\n", "lignes", "code", "paquet" }
    { print; lines += $1; code += $2 }
    END { printf "%7d %7d  %s\n", lines, code, "cœur du nœud" }'
