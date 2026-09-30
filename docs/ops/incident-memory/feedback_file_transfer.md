---
name: file_transfer_to_server
description: How to transfer files from local Windows to frontier-intelligence server
type: feedback
---

Use `wsl rsync` for syncing files to the server — user prefers this over individual `scp` calls. WSL is available.

**Why:** rsync is faster, handles directories, and avoids missing files. WSL provides rsync on Windows.

**How to apply:**
- From git bash / terminal on Windows, always use `wsl rsync` prefix:
  ```bash
  wsl rsync -av --exclude='.env' --exclude='sessions/' --exclude='__pycache__' \
    /mnt/d/Workspace/frontier-intelligence/ \
    frontier-intelligence:/opt/frontier-intelligence/
  ```
- For individual files:
  ```bash
  wsl rsync -av /mnt/c/Users/promo/AppData/Local/Temp/myfile.py \
    frontier-intelligence:/opt/frontier-intelligence/worker/myfile.py
  ```
- Fallback `scp` only if wsl rsync somehow fails
- NEVER write files on server with SSH heredocs (quote escaping is a nightmare)
- Preferred workflow: Write file locally → `wsl rsync` → `ssh frontier-intelligence "docker compose restart <service>"`
