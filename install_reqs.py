import subprocess, sys, os
rpath = "c:\\Users\\chonk\\Desktop\\yt-local\\requirements.txt"
with open(rpath) as f:
    lines = [l.strip() for l in f if l.strip() and not l.startswith("#")]
for pkg in lines:
    r = subprocess.run([sys.executable, "-p", "pip", "-i", pkg])
    print(f"Inst {pkg}: code={r.returncode}")
print("PIP_DONE")
