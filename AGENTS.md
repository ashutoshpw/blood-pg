# BloodPG engineering

Read docs/plan.md, docs/architecture.md and the ADR first. Preserve existing work. The bootstrap was the only direct main change. Use isolated tracking branches and reviewed PRs. Use the T3-provisioned worktree for delegated tasks. For manual branches use ~/.worktrees/<org>/<repo>/<branch> (pr-<number> for existing PRs), git worktree add with --track -b and the intended origin ref, never detached. No force pushes or bypassing hooks.

Stay inside the assigned path. Remove its .pending when adding code. Keep local build instructions, evidence and unresolved contracts in that directory. The integration owner maintains shared docs and CI via reviewed PRs. Keep commits small, test first where possible, run scripts/check before delivery, and preserve failures with seeds. Reassess after three failed attempts. Never silence errors, skip failing tests or make an unsupported operation succeed.

Engine code is original Blood. Use blood guide std and blood map to verify signatures. Test tooling may use Python 3.10+ standard library and Bash. No borrowed pgrust code, fixtures or generated translations. Record sources and licenses. No production endpoints, user data, real secrets, deployments, paid services or unreviewed TLS/crypto. Use private temporary directories and local sockets.

Report branch, exact SHA, PR URL, commands and results, unverified cases, provenance and next dependency. Only the parent integrates after review and green checks. Repair findings on the owning branch.
