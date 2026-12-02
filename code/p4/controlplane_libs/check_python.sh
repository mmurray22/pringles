for f in view_change.py portsetup.py tables.py headers.py helper.py; do
  cp "$f" "$f.py2bak"                      # keep the original
  python3 - "$f" <<'EOF'
import sys, re
p = sys.argv[1]
lines = open(p).read().split("\n")
out = []
for line in lines:
    lead = re.match(r"[ \t]*", line).group(0)
    out.append(lead.expandtabs(8) + line[len(lead):])   # leading whitespace only; tabs inside strings untouched
open(p, "w").write("\n".join(out))
EOF
  python3 -m py_compile "$f" && echo "$f OK"
done
