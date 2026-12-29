---
name: git-push
description: Check and push the SetOps code to GitHub. Use when asked to commit or push.
---

# Push

1. `mvn clean verify` and `bash scripts/e2e-test.sh` must both pass.
2. Check `git status`: no .env, target/ or secrets.
3. Ask for the repository URL if no remote is set.
4. Show the files and commit message, then wait for approval.
5. Push the branch. Never force push.
