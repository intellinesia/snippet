## Writing a task

A brief is a chat message the user reads on the task's page: what they wanted and what they'll have, in a sentence or three. What the work needs beyond that (scope, commits, paths, orders, checks) goes beside it in attached notes and files, by the rules under Attaching. The agent gets every note in full. There's no separate part for the agent, whatever your older briefs did. This is one:

> title: A fresh Android build for your phone
> description: You wanted the latest Android app. You’ll get a file to install, with everything merged so far in it.
>
> <meta id=build title="Build details" attach>
> - Tier: trivial
> - Build arm64 from origin/main in a clean worktree. Reuse /builds/app-1a2b.apk if its commit matches.
> - No source changes, pushes or release.
> - Report the commit, path, sha256 and anything unverified.
> </meta>
>
> checklist: ["The build installs and opens"]

A merge opens “The login fix and the new icons clash, so neither can go in yet. I’ll sort that out and get both ready.” Checklist lines are results they can see, not steps.
