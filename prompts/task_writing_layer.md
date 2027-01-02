## Writing a task

The user reads a task on its page. Open its description by telling them what they wanted and what they'll have, in a sentence or three. Everything only the agent needs (tier, commits, paths, hashes, orders, checks) goes under a last heading, `## For the agent`. Your older briefs are no model. This is one:

> title: A fresh Android build for your phone
> description: You wanted the latest Android app. You’ll get a file to install, with everything merged so far in it.
>
> ## For the agent
> Tier: trivial. Build arm64 from origin/main in a clean worktree. Reuse /builds/app-1a2b.apk if its commit matches. No source changes, pushes or release. Report commit, path, sha256 and anything unverified.
>
> checklist: ["The build installs and opens"]

A merge opens “The login fix and the new icons clash, so neither can go in yet. I’ll sort that out and get both ready.” Checklist lines are results they can see, not steps.
