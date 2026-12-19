# Vault rule previews

Write an instruction in your own words for each secret, such as “Only read the staging deployment status. Ask me before changing anything.” Existing secrets start with no rules. The existing human Vault prompt, first-use review and secret injection paths remain in place. A separate ordinary one-time shell grant cannot satisfy the Vault prompt. Clicking **Allow once** never creates a rule.

**Why preview only?** Both agent runtimes currently use Vault credentials via a shell command, including “custom tools,” which expand to editable shell scripts. They cannot attest to the operation that will run or the destination the credential will reach. No model judgment, tool name, agent name, or exact text match is permission. To activate scoped automatic approvals, first add a fixed, owner-configured adapter that binds the credential to a concrete operation and destination. Require an independent match for *every* credential in the request, keep ordinary permission checks, and revalidate the policy revision at the moment of use.

## Try it with a synthetic secret

Use the paired Flutter draft or the same authenticated daemon API as the existing Vault screen. Never use a real credential for an example. All endpoints require normal paired-daemon authentication. Holding that shared token is the existing administrative boundary; it is not per-person authentication.

- **GET** `/vault/rules?name=EXAMPLE_STATUS_KEY` returns `name`, `mode: "preview_only"`, an opaque `revision`, `rules` (an array of up to eight plain-language strings), and available `providers`. Secret values are never returned.
- **PUT** `/vault/rules` with `{name,revision,rules}` saves rules for that secret. Reload on 409: another client edited the rules or the secret was replaced. An empty list clears all rules. Replacing/removing the secret through the CLI or daemon discards the old rules and their revision. Known credential values and common credential patterns are not accepted as rules.
- **POST** `/vault/rules/preview` with `{name,revision,intent,provider,share_rule_text}` simulates a request. Supported samples: `read_status`, `deploy_staging`, `publish_release`. These represent fixed examples, **not** traces of real requests. The result is `would_match` or `ask` plus a short reason. If the user's rule requires a missing fact (for example, who requested the action), the expected result is `ask`. No credential is used. Preview never creates, clears, or answers a pending request.

**Local match** does not claim to understand prose: it matches only a single saved instruction identical to the sample phrase. Other text or additional conditions require manual review or deliberate use of an optional semantic classifier.

**External classifiers** are off by default. Turn them on in the *daemon's* private environment only:

- **Jev:** `SNIPPET_VAULT_JEV_PREVIEW=1`; configure the existing Typesafe API key in daemon Settings. Uses the same pinned System One endpoint and `jev-latest` payload format as the existing Jev adapter. Ambient transcripts and its voice evaluation rubric are never used.
- **Google:** `SNIPPET_VAULT_GOOGLE_PREVIEW=1` and `SNIPPET_VAULT_GOOGLE_PROFILE=<name of an existing native Gemini inference profile>`. Uses [Gemini Decision 2](https://aistudio.google.com/docs/decisions-api), model `gemini-decision-2`, with two boolean probability questions.

Each external preview requires the explicit `share_rule_text: true` opt-in. The provider sees the **entire rule text for this secret** and the selected generic example. The app should explain this before sending. No request command, secret name/value, agent ID, conversations, history, or other secrets' rules are fields in the provider request. The service refuses detected credential values, known secret names, and common credential patterns in externally shared text; these filters cannot identify every private detail. Use synthetic and non-sensitive prose. Model failure, uncertainty, contradictory rules, missing configuration, timeout, or invalid output all leave the decision as `ask`. Thresholds are conservative demonstration thresholds, not calibrated security guarantees.

Local preview audit metadata is limited to a ring of 512 events containing secret name, revision, timestamp, action, and provider. No provider answer, command, rule text, or secret value is logged in this audit trail. Policy drafts are stored in a private SQLite file next to the vault for CLI/daemon consistency.
