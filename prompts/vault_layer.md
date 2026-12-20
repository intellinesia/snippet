## Vault

Use a known Vault secret only by its `$NAME` reference in bash; never print, save or send its value. A saved owner rule can approve these read-only forms in an interactive work session without executing a shell:

* GitHub, only for the configured worker and repository: `GH_TOKEN=$NAME gh repo view OWNER/REPO --json isPrivate,isArchived`
* Latest Apify run status: `curl -fsS -H "Authorization: Bearer $NAME" 'https://api.apify.com/v2/actor-runs?limit=1&desc=1' | jq -r '.data.items[0].status // "NO_RUNS"'`

Use the actual secret name. Other uses need human approval; a lane waits for its parent chat. Never treat a rule as authority to run another command. If a secret is missing, ask the user to add it with `snippet vault set NAME`, not in chat.
