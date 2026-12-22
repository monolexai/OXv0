ox-runtime — native engine for OX

Usage:
  ox-runtime send --socket ABS --session ID --sender-kind human|agent --sender-id ID --message-id ID --text TEXT [--mode prompt|steer] [--admission-id ID]
  ox-runtime control help
  ox-runtime rpc [--session <session.jsonl|local-id|prefix>]
  ox-runtime import-session <legacy.jsonl>
  ox-runtime login [provider] [--api-key]
  ox-runtime logout [provider]
  ox-runtime providers | logged-in
  ox-runtime service jev --stdio
  ox-runtime service jev import <private-key-file>
  ox-runtime models-refresh [provider]
  ox-runtime models [--json]
  ox-runtime model-catalog check | validate CATALOG.json | update | apply
  ox-runtime --help

`models` prints the native account-filtered provider/id names. `models --json`
reads composed native metadata independently of any engine or journal. It keeps
provider and model ID separate, includes per-model thinking metadata and reports
the exact agent directory/auth configuration selectors without credentials.
The JSON is explicitly partial (up to 2,048 rows and a bounded byte budget),
with shown/known counts and unavailable-provider diagnostics. It neither
refreshes authentication/models nor writes defaults, and makes no current-model,
live-entitlement or New/SDK claim. Existing model-catalog management is separate.

Prompt access and durable admission:
Prompt access uses an existing private root socket without taking TUI control.
Normal prompts enter the existing follow-up queue; steer requires a running
model turn. Requests without admissionId retain the memory-resident queue.
Historical external-prompt receipts are record-only; reopening does not replay
that queue.
Opt in with send --admission-id ID or RPC prompt admissionId plus the captured
sessionId (expectedSessionId is an alias):
  {"type":"prompt","id":"rpc-1","sessionId":"SESSION_ID","admissionId":"job-1","message":"Inspect this text"}
The actor syncs recoverable intent before acknowledging it. The receipt is not
execution completion. Reuse the same ID and exact original payload after a lost
ACK; different text, images, mode or origin returns AdmissionConflict.
get_admission, list_admissions, resume_admission and cancel_admission require the
same sessionId; single-item operations also require admissionId. Stale session
targets are refused before reading or changing the active session. list_admissions
accepts after and limit (default 32, maximum 128).
After restart, queued intent is paused and previously running intent is uncertain.
Recovery invokes no provider or tool. Only paused intent without a running fence
can resume explicitly while idle. Cancel stops future scheduling; it cannot undo
an uncertain external effect. Active work uses abort before cancellation.
Legacy record-only submissions remain observable and cannot use durable resume.

Runtime control: run ox-runtime control help for artifact staging, compatibility
checks, explicit replacement/rollback and metadata-only supervisor commands.
Socket lifecycle commands currently require Unix. Selecting an artifact affects
control start; it does not replace a running root or replay input automatically.

macOS execution controls (opt-in):
  OX_SANDBOX=off|read_only|workspace_write (default off)
  OX_APPROVAL=never|ask_writes (default never; ask_writes requires a sandbox)
Restricted shell and native file tools execute under the OS sandbox. Network is
denied; workspace_write allows writes only in cwd, excluding protected OX/auth
and .git storage. System runtime files remain readable. Process hooks/extensions
are disabled. Unsupported platforms reject required sandbox startup.
Model write/edit/bash requests can wait for a one-use decision:
  {"type":"execution_decision","id":"rpc-decision","request_id":"APPROVAL_ID","allow":true}
TUI: /approve APPROVAL_ID or /deny APPROVAL_ID. Cancel/expiry denies; a decision
never relaxes sandbox permissions. Direct user !commands are already explicit
requests and run inside the sandbox without a second approval. Child approvals
travel through parent supervisors to the root UI. Every hop binds a one-use ID
to child, attempt and inner request; stale/duplicate decisions are rejected.
tool-worker is an internal bounded stdin/stdout native-file entry, not an AI loop.
Lost mutating-worker acknowledgements stop automatic continuation and persist an
uncertain outcome; inspect affected files before retrying. Replies are flushed
before worker shutdown.

Native subagents (RPC and the model-visible agent tool):
  {"type":"agent","id":"rpc-1","request":{"operation":"spawn","request_id":"job-1","task":"Inspect this supplied text"}}
  {"type":"agent","id":"rpc-2","request":{"operation":"list"}}
  {"type":"agent","id":"rpc-3","request":{"operation":"wait","child_id":"ID","timeout_ms":10000}}
Model agent arguments use {"request":{...}} with a closed schema per operation.
Direct RPC request objects stay strict; unrelated operation fields are rejected.
Other operations: send {child_id,delivery_id,text}, cancel {child_id,request_id},
close {child_id}, resume {child_id,request_id,task}. Spawn/resume/delivery IDs
must be reused for retries of the same request; conflicting payloads are refused.
Spawn options: model="provider/model" (default current configured model),
tools="none"|"read_only"|"inherit" (default none), reasoning_effort="low" or another
supported level, max_output_tokens=1..8192 (default 2048,
sent as the provider request ceiling; not an exact monetary budget).
An omitted reasoning effort selects low when available, otherwise off/minimal
or the model's first supported level. The selected level is recorded before any
model request and restored on resume. Explicit unsupported levels fail preflight.
OX_TOOL_POLICY=none|read_only|inherit sets the parent native-tool ceiling.
Child requests are intersected with that ceiling, including on resume.
read_only allows read/ls/find/grep, blocks write/edit/bash, and disables process
extensions/hooks. It is a native tool policy, not a path-scoped OS sandbox.
Agent settings: the agents object in ~/.ox/engine-settings.json, or an explicit
OX_AGENT_CONFIG JSON override: executor (subprocess) and
default_max_output_tokens (2048). Delegation has no depth, count or reservation;
every agent can spawn. agent list.policy reports the effective snapshot.
Graph identity is ROOT/00/01 using variable-width radix32 segments: VV -> 100.
TUI depth is OX, OX/OX, OX/OX/OX. Existing UUID journal IDs remain compatible;
direct-child control accepts the hierarchy address as child_id too.
Graph operations: post {message_id,to,text,target_attempt?,reply_to?};
report/escalate {message_id,text,to?,reply_to?}; ask_parent {message_id,text,reply_to?};
receive {limit?,timeout_ms?}; ack {delivery_keys}; network {offset?}.
At a child, network queues a directory page into receive. Explicitly ack after
reading. Peer mail is data, never a user instruction or approval. Restart archives
old-attempt mail; it is not replayed into a new model turn.
Every address of the root can message every other address with any kind.
Admission can return queued, delivered, read or rejected. Queued is not delivery.
Each child has its own canonical session. Inherit delegates native built-in tools; process
extensions/hooks remain unavailable to children. Inherited tools never widen.
Tool inheritance alone does not enable an OS sandbox or broaden the parent's tools;
the separately configured OX_SANDBOX policy is inherited by native children.
Wait timeout observes ongoing work; it does not cancel it. Close requires a
terminal child. Resume starts a new explicit attempt with prior child context;
unknown tool outcomes require reconciliation and are not automatically replayed.
Parent shutdown stops children; parent restart records interrupted state.
Child session files are retained next to the parent under <parent>.agents/.
See https://docs.monolex.ai/guides/ox-thinking for branch addresses and messages.

model-catalog check reports the embedded, OpenCLIs-installed, explicitly applied,
and provider-cache identities separately. validate checks a staged JSON payload's
schema and model metadata without applying it. update runs the fixed OpenCLIs
ox-model-catalog package install and verifies its manager receipt, archive
identity and payload bytes, but leaves OX's applied version untouched. apply requires that verified
install, copies the payload to an OX-owned immutable snapshot, and atomically
pins its version and SHA-256. Later OpenCLIs updates do not take effect until
another apply. This metadata cannot add a provider transport or grant account
access. A model appears only if its provider catalog or local override also
allows it. An invalid applied snapshot causes a catalog error; a live root keeps
its last valid model list. The applied payload also provides a reviewed
codexCatalogClientVersion fallback. Discovery verifies Codex installations in
the user's managed binary directories and PATH, then uses the newest reported
version. An older shell/toolchain installation cannot hide the newer catalog.
model-catalog check reports the selected executable and version.
A CLI upgrade is detected without rebuilding OX. Native Codex credentials and
account catalogs are never imported. Offline reads do not execute the CLI.

models-refresh without an argument fetches the authenticated Codex catalog and
atomically saves codex-models.json in the agent directory. models-refresh xai
fetches available text models from xAI's language-model catalog and atomically
saves xai-models.json separately. models-refresh openrouter fetches the account's
text models and supported reasoning levels into openrouter-models.json.
models-refresh with any other provider asks that company's own list with the
stored key and saves <provider>-models.json: models it no longer serves leave
the list, and new ones enter it with the limits and reasoning levels the company
states. Amazon Bedrock, Azure, Cloudflare and Vertex have no such list here.
Login refreshes that company's cache.
To bound an OpenRouter conversation's generated tokens, set
`"providerMaxOutputTokens": {"openrouter": 256}` in the agent directory's engine-settings.json.
Opening /model shows cached models immediately and refreshes in the background.
Successful account-scoped snapshots are reused for one minute; a changed client
version or auth scope makes discovery due immediately. Search text and selection
survive updates. Closing the picker discards its late reply. Failed refreshes
retain the previous valid cache; account changes still invalidate the old
account's models. Reopen /model to read an external refresh.
Built-in models are an offline fallback; each valid provider cache selects the
models seen at its last successful refresh. Applied curated metadata takes precedence for known
xAI IDs. New xAI IDs use server context and reasoning levels that OX can request;
unsupported server levels are omitted. Without a supported server default, OX
uses the provider's default behavior. Missing context stays unknown.
Optional agent-directory models.json is an array of records:
[{"provider":"openai-codex","id":"model-id","name":"Label","thinkingLevels":["low","high"],"defaultThinking":"low","contextWindow":272000}]
User records replace matching provider/id metadata or add a model to an existing
native provider. A grouped providers.<provider>.modelOverrides.<id> object can
override the name or contextWindow of an existing model. Neither format accepts
credentials or endpoint overrides. Local overrides apply after provider caches.
A models.json entry that cannot be read is skipped, and the list names it; every
other model stays. The same holds for a whole file that cannot be read.
Additional fixed Chat Completions routes: openrouter, deepseek, groq, cerebras,
together, nvidia, moonshotai, baseten, huggingface and zai. For providers without
a bundled model, add the provider's exact model ID through models.json before
selection. Authentication listings explicitly label storage-only providers;
storing credentials does not imply that their request protocol is implemented.

Native process tools: agent-directory process-tools.json registers explicit
executables without loading JavaScript. Each record has name (unique ext_ prefix),
description, parameters (JSON object schema), executable (absolute path), and
optional args. The executable receives args followed by one JSON argument string.
stdout/stderr become tool output; nonzero exit becomes a tool failure. Tools run
in the active session cwd with its OX_SESSION_ID and a 120-second timeout.
Cancellation uses the existing subprocess lifecycle. Argument JSON is limited to
32 KiB. A configuration file that cannot be read or parsed adds nothing; the
runtime's error output names it. Only the user agent directory is read, never
project-local extension manifests.
Example:
[{"name":"ext_echo","description":"Echo JSON","parameters":{"type":"object"},"executable":"/usr/bin/printf","args":["%s"]}]
process-hooks.json uses the same record shape. A record belongs to event E when
its name is ext_E or starts with ext_E_. before_tool and after_tool hooks receive
{event,tool,arguments,result}; session_start hooks receive
{event,source,sessionId,sessionFile,cwd} with source startup, resume or compact.
Each hook receives its event JSON on stdin and as its final argument. A hook's
outcome is shown and never stops or fails a tool. Tool hook output is drained,
not mixed into tool output. Tool hooks have a five-second deadline; cancelled
operations skip after-hooks. session_start hooks run once, in the first turn
after the root session opens, is replaced or is compacted, before the model
request, with a 30-second deadline. Their stdout, or its
hookSpecificOutput.additionalContext when stdout is that JSON, becomes a hidden
session_start message the model reads, after the line "SessionStart hook
additional context:". No hook owns AgentState.

Persistent model-tool terminals: pty_run, pty_write, pty_read, pty_resize,
pty_close and pty_list use a native PTY owned by the current root session.
Pass the complete returned handle for continuation and next_offset for the next
output window. These tools do not attach to existing external CLI terminals.
Root policy must allow Bash; children do not inherit persistent PTY authority.
Writes/resizes recheck the captured execution policy, and approval cannot widen
the sandbox. Session replacement invalidates old handles and stops their owners.
Defaults: 8 live processes, 32 retained handles, 256 KiB retained output, 16 KiB
per read, 64 KiB per input write, 120 s idle and 600 s total lifetime. Receipts
report discarded output, exit and cleanup uncertainty separately. Do not retry
an uncertain or partially acknowledged write automatically.
Unix uses an owned terminal/process group. Windows uses ConPTY and an owned Job
Object with Git Bash; required sandbox policies are unsupported on Windows and
fail before launch.

MCP tools: agent-directory mcp-servers.json registers explicit stdio servers:
  {"servers":[{"name":"notes","transport":"stdio","command":"/absolute/notes-mcp","args":[],"cwd":"/absolute/workspace","startupTimeoutMs":5000,"callTimeoutMs":30000}]}
Command and cwd must be absolute existing paths. Servers launch with direct argv
and a minimal environment; parent credential variables are not inherited.
Only root agents with inherited tool policy and sandbox=off may use MCP.
Restricted execution and HTTP/SSE transports are explicitly unsupported; MCP
requests are never translated into Bash. Missing, unreadable or unparsable
configuration exposes no tools; the runtime's error output names the file.
Initialization and tool discovery run once per selected session. The model sees
only discovered mcp_ tools, and calls use that same connection/catalog snapshot.
Start a new session to load changed configuration or replace a closed connection.
Bounds include 8 servers, 128 tools, 128 KiB protocol frames and 64 KiB arguments.
Startup/call defaults are 5 s/30 s; initialization has a 30 s aggregate ceiling.
Server descriptions/results are untrusted data. Connection loss after a request
may leave an effect uncertain: the turn stops without reconnecting or retrying.
Cancellation/session retirement stops the owned connection and retains cleanup
custody. Reaping a server does not prove that external effects were rolled back.

The painter normally starts the sibling engine automatically. RPC uses flat
LF-JSON over stdin/stdout. Supported commands: prompt, abort, abort_retry, retry, set_auto_retry, get_state,
compact, handoff, plan, abort_compaction, set_auto_compaction, set_transport, set_http_idle_timeout,
set_project_trust,
set_template_paths,
set_skill_paths, get_skills,
get_templates,
submit_queued, get_admission, list_admissions, resume_admission, cancel_admission,
get_messages, get_entries, get_tree, get_session_stats, get_available_models,
get_available_thinking_levels, set_session_name, delete_session, import_jsonl,
set_model, set_model_role, set_thinking_level, set_model_thinking_level, cycle_model, cycle_thinking_level,
set_account_policy, set_auth_dispatch_policy,
export_jsonl, new_session, switch_session. import_jsonl takes inputPath and optional cwd;
export_jsonl takes outputPath. Session replacement validates the target before
cancelling a turn and drains outgoing events before activating the replacement. delete_session
accepts sessionPath and rejects active/locked/invalid sessions. set_session_name accepts name
and an optional sessionPath for renaming a selected file without switching.

handoff (or compact with method=handoff) accepts optional customInstructions and requires an idle session without
queued input or active children. It writes a bounded handoff document, prepares
a linked session seeded with that document, and activates through the normal
session barrier. Failure or cancellation keeps the original session active.
plan accepts action enter/status/refine/approve/cancel. Planning narrows the tool
ceiling to read-only. Refine requires nonempty notes and sends exactly those notes;
review clients retain status.expected and document.id and send them as expected
and documentId. Changed sessions or documents are refused before any action.
Approve exits planning and queues the saved document for execution. Cancel exits
planning without running the document. Neither action expands a child's authority.
set_model_role stores only task, compact or plan provider/model selections; the
default model remains in its existing preference fields.
Standalone +Nk and +Nk! directives bound one prompt's output-token budget. The
advisory form only reports usage; the hard form refuses child spawn at the ceiling
or when usage is incomplete. It does not retroactively cancel existing children.
fork(entryId) creates a new path before a selected user message and returns its
text for the editor. clone copies the current path. navigate_tree(entryId) changes
the active branch in the same archive while idle; optional label is persisted.
get_fork_messages lists nonempty user messages across the archive. set_entry_label
takes entryId and a string label (null clears it). navigate_tree with summarize:true
and optional customInstructions summarizes the departing suffix before activation.
Failure/cancellation retains the original branch; successful summary and reported
usage append as branch_summary after the event barrier. Tools are disabled for
summary generation. New queued input is rejected during the branch transition.

Accepted user prompts emit a user message event before the assistant starts;
queued input emits the same event when delivered. cycle_model selects the next
authenticated native model and returns the current model/thinking snapshot.

steer and follow_up queue text and optional images in the engine.
Ordinary queue snapshots contain text only. clear_queue returns and removes queued
text plus aligned steeringImages/followUpImages arrays when images exist. set_steering_mode and
set_follow_up_mode accept one-at-a-time (default) or all. Steering is delivered
between completed turns; follow-up waits until tool and steering work is finished.
Session replacement clears pending queues. Delivered images are recorded in JSONL.
Mode setters update the live engine when persist is omitted; persist:true saves
future-session defaults and returns savedOnly without changing the active policy.
submit_queued(message:string,followUp:boolean,sessionGeneration:u64) atomically
admits deferred text and schedules an idle engine to resume. Stale generations
are rejected before mutation. Active turns consume it at their queue boundary;
ordinary steer/follow_up commands retain their queue-only admission semantics.

compact accepts optional customInstructions and appends one branch checkpoint
after successful bounded summaries. abort_compaction preserves existing history.
set_auto_compaction(enabled:boolean) enables pre-request/post-run thresholds when
an explicit context window exceeds retained/reserve budgets. Automatic compaction
is enabled by default and acts for a model whose explicit window
exceeds those budgets (it waits for any other); a saved autoCompactionEnabled false
(settings Auto-compact, or set_auto_compaction with persist) starts it off, and a
chosen on is refused for a model without such a window. Explicit context
errors allow one compact-and-retry per prompt; successful context overflow compacts
without repeating the answer. A matching-model length stop below the original
output budget also allows one compact-and-retry; ordinary output-cap exhaustion
does not. Truncated replies and skipped tool results remain in JSONL and are
excluded from the engine's model context until a successful compaction or session
reload rebuilds it; a process restart restores the archive. Broader recovery
and provider-specific lifecycle coverage remain open.
An image block carries its MIME type and base64 data, for example
{"type":"image","mimeType":"image/png","data":"base64"}.
Responses assistant records preserve the requested model in model, the server's
reported model in responseModel, and the credential-free request origin in diagnostics.
The request system context identifies OX separately from the selected provider/model;
an assistant's self-description alone is not evidence of which API model ran.
OX accepts PNG, JPEG, WebP and GIF, including prompts with images alone.
It checks the MIME type and base64 encoding before adding the user message.
When the selected model has an image resize profile, OX uses that profile
to prepare the image and records changes in its dimensions or orientation.
The provider may impose additional limits. Native read can return image
tool results. Anthropic keeps images inside tool_result;
Responses/Completions project labelled images after the complete tool-result group,
without changing the canonical session journal.

Provider configuration (engine only): set OXV0_BASE_URL (for example an HTTPS
API base ending in /v1) and OXV0_MODEL together. OXV0_API_KEY is an optional
credential (Bearer for OpenAI, x-api-key for Anthropic). Explicit endpoints do not
receive ambient stored credentials. Without explicit configuration, the engine
uses its authenticated model catalog and saved default; xAI is the startup default
when present. /model selects another authenticated provider/model.
The initial adapter supports OpenAI-compatible text chat completions with SSE.
Completions reasoning_content/reasoning/reasoning_text stream as separate thinking
deltas and retain their first field signature for same-model replay. Duplicate aliases
are consumed once. Structured reasoning_details and refusal content remain unsupported.
OXV0_API selects openai-completions (default), openai-responses or anthropic-messages. The Responses
adapter uses the same explicit base/model/key configuration with /responses,
preserves call/item identity, and requires a terminal completed/incomplete event.
Responses supports text, function tools and reasoning summaries with encrypted
signature replay scoped to the same API/provider/model. Codex OAuth uses
OXV0_PROVIDER=openai-codex with OXV0_MODEL=gpt-5.5, the stored subscription
credential and fixed ChatGPT Codex endpoint. API identity remains separate from
ordinary Responses. Codex does not accept max_output_tokens; local byte limits
and cancellation still apply. Responses adapters also support explicit WebSocket transport. Incomplete output caused by
max_output_tokens maps to length; other incomplete reasons fail explicitly.
Anthropic uses /messages with a versioned base such as https://api.anthropic.com/v1,
API version 2023-06-01, and a default8192 output-token cap. OXV0_MAX_TOKENS overrides
output limits and OXV0_CONTEXT_WINDOW supplies context capacity (positive integer
counts; output cannot exceed supplied context). Codex rejects OXV0_MAX_TOKENS.
Text, images, tools,
thinking/signature replay and reported cache usage are supported. message_stop is
required before journal commit. OAuth, model-limit catalogs, thinking controls,
server tools and extended cache options remain pending.
HTTP is allowed on loopback for local providers; other endpoints require HTTPS.
Transient provider/transport failures retry up to3 times after2s/4s/8s. Account,
billing limits do not retry; recognized context errors use the separate bounded
compaction recovery only when enabled. Error bodies are classified
internally and never echoed; unreadable/oversized error bodies fail without retry.
abort_retry cancels backoff only; abort cancels active work. set_auto_retry accepts
enabled:boolean for the active engine; persist:true saves future-session defaults.
get_state exposes
isRetrying,retryAttempt and autoRetryEnabled. A terminal failed attempt is retained
with its partial text and typed failure facts; failed attempts remain outside model
context and do not execute tools. Manual retry is opt-in and requires an idle failed
turn, no queued inputs and no uncertain tool effects. Model/thinking changes during
a turn are queued and generation-fenced until settlement. SDK-level retries and
Retry-After remain separate policy work.
Native ls includes dotfiles and directory / suffixes, with a default 500-entry and
50 KiB output limit. Directory scans are bounded to 100000 entries or 8 MiB names;
non-UTF-8 filenames fail explicitly. Names use ICU root collation. Tool paths normalize Unicode
spaces and @ prefixes, expand ~, and accept local file URLs. Read additionally tries
macOS screenshot AM/PM, NFD and curly-apostrophe variants; writes retain exact destinations.
Native find supports basename/path globs, fd smart-case matching, hidden files and
.gitignore/.ignore/.fdignore rules. Nested repository ignore boundaries and searches
outside Git are covered by an actual fd oracle. Defaults:1000 results or50KiB.
Scans are capped at100000 entries and8MiB matched path bytes. Results sort deterministically;
fd's timing-dependent order/limited subset, global fd ignore and Windows parity remain open.
Native grep uses ripgrep's Rust matcher/searcher libraries, without spawning rg. It supports
regex/literal, ignoreCase, glob overrides and context. Defaults:100 matches,500 UTF16 units
per displayed line,50KiB output. Bounds:8MiB/file,256MiB scanned bytes,100000 directory
entries,8MiB formatted output. Reduce path/context/limit when a bound is exceeded.
Matching and file reads observe cancellation; Unix FIFOs are rejected without waiting.
Search ordering is deterministic; full rg ordering, Windows and Unicode cut edges remain open.
The native bash tool supports session cwd, streamed output, exit status and a
120-second default timeout (per-call timeout may be up to 86400 seconds). Output
capture is capped at 256 KiB; additional bytes are drained until completion.
Unix cancellation terminates the isolated tool process group and reaps its leader.
Windows native tools retain an owned Job Object for descendant cleanup. Cleanup
timeouts retain custody and report uncertainty instead of claiming completion.
At most 32 provider/tool rounds are
admitted per prompt; unknown tools become error results for the next model turn.
Native read/write/edit operate on UTF-8 text relative to the engine session cwd,
with absolute paths and ~/ expansion supported. read returns at most 2000 lines
or 50 KiB; offset and limit are positive line counts. Text files and resulting
writes are capped at 8 MiB. edit accepts disjoint oldText/newText edits
against the original content and preserves BOM/CRLF. Missing, ambiguous,
overlapping or identical replacements fail before changing file content.
Edit tries exact matches, then NFKC/quote/dash/space normalization while preserving
untouched LF-normalized line blocks. Normalized duplicates and overlapping matches
are rejected; fuzzy matching cannot create an empty match. Fuzzy line indexing is
capped at 200000 lines. Successful edits return the actual display diff and unified
patch in tool details. Diff computation precedes writing; patches over 512 KiB or
files over 200000 diff lines are rejected without mutation. Display diffs cap at
50 KiB with an explicit marker while the patch remains complete. read also accepts
PNG, JPEG, GIF and WebP. It detects images from their file signatures and
reads the entire image. Use offset and limit for text only.
The session's recorded model must match the configured model before prompting.
set_model selects a supported configured catalog entry while idle;
set_thinking_level accepts that model's supported levels. Unsupported selections
fail before journal changes. persist:true saves defaults for future sessions and
returns savedOnly; it does not change the active session. The engine owns these
defaults, including model, thinking, transport, policies and resource paths.
Provider errors, incomplete streams and HTTP failures never become successful
assistant messages. Raw provider error bodies and credentials are not emitted.
Reported OpenAI-compatible usage is normalized into input/output/cacheRead/cacheWrite.
Reasoning is retained without adding it twice to output. Missing provider counts
remain unknown; session stats distinguish partial totals. Model pricing is not
configured yet, so cost remains unavailable instead of an estimated charge.
Resumed context follows the latest compaction and its kept entries; custom and
branch summaries become model messages, while excluded bash entries remain out
of model context. All original archive entries remain in the session file.

The activity estimate and auto thinking ask one judging model: judgeModel in
settings.json (provider/model), or TypeSafe Jev with the typesafe API key when it
is absent. It runs in a session-independent service process. In 02, Settings >
Judges picks the model and provides hidden TypeSafe key entry, stored-key removal
and an explicit synthetic test. Saving a key does
not enable activity; turning activity off keeps the key. TYPESAFE_API_KEY has
precedence over stored auth. Use the explicit import command to import a key file.

Authentication commands: login [provider] [--api-key], logout [provider], providers,
logged-in. The OSOX ox-auth crate handles these commands. The default
OX_AUTH_BACKEND=file stores credentials in ~/.ox/auth/auth.json.
OX_AUTH_BACKEND=keyring explicitly selects native credential storage under the
same auth owner scope (macOS Keychain, Windows Credential Manager or Linux Secret
Service). Backend selection does not copy credentials or fall back to a file
account; missing entries and access/update failures are reported explicitly.
Credentials never enter the TUI protocol or session.
Set OX_AUTH_DIR to select the directory that holds an existing auth.json.
Subsequent reads and refreshes use that directory.
Auth requests have a60s total deadline (connect15s/read/write30s). One owned auth
worker may remain after a turn cancellation; engine shutdown waits at most1s for
blocking workers after the actor finishes. Refresh writeback is conditional on
the original credential still being current, so a newer login/logout wins.

Account policy defaults to follow_owner_selection for each new request attempt.
set_account_policy accepts policy:{"mode":"follow_owner_selection"} or
pinCurrent:true to capture the selected provider account without supplying secrets.
An explicit pinned_account policy uses providerId, ownerScope and accountRef;
an account/provider mismatch fails before HTTP and does not change the model.
set_auth_dispatch_policy accepts policy:"capture_time" (default) or "send_time".
send_time rechecks the owner selection at dispatch; same-owner token refresh is
allowed, and a later account change does not cancel an already admitted request.
Both settings require idle admission, persist in the session on live changes,
and support persist:true for future defaults only. Resume retains the session
policy. get_state reports accountPolicy/authDispatchPolicy; canonical dispatch
receipts contain nonsecret identity and outcome fields.
get_last_assistant_text returns active-branch assistant text only. export_html
accepts optional outputPath and creates a standalone escaped active-branch view;
omitting the path creates a unique session-UUID.html in the session cwd. JSONL
export remains the complete archive format, including inactive branches.
Settings persist:true saves defaults for future sessions and returns savedOnly
with savedDefaults; it does not change the active JSONL session. Supported defaults
include model, supported thinking levels, account/dispatch policy,
SSE/auto/WebSocket transport, HTTP idle timeout and explicit
skill/template paths. Defaults live in agentDir/engine-settings.json under one
OS lock with atomic replacement. Unknown file keys are preserved but not exposed
to the TUI. Existing session model selections take precedence on resume.
set_model_thinking_level requires modelKey (provider/model), level (supported
effort or null to clear), and persist:true. It saves a per-model default without
changing the active turn. New sessions and subsequent model selections apply it;
explicit recorded thinking choices remain authoritative on resume. Older painter
modelThinkingLevels are read until the first engine-owned save.
set_auto_retry, set_auto_compaction, set_steering_mode and set_follow_up_mode
also accept persist:true to save defaults without changing the active policy.
The TUI Settings menu applies these policies live, then saves them for subsequent
launches; a save failure is reported separately. /new retains these live policies,
while a fresh process loads the saved defaults. The model and thinking level of a
new session come from where a fresh process takes them: a native launch's
settings or the saved defaults.
Without explicit provider configuration, the engine exposes supported models
for credentials in the auth store or provider environment. Model selection is
committed to the session and activates its native adapter before the next turn.
Login updates this catalog in the running process; the TUI selects its login
default after successful authentication. Reopening restores the session's model.
Alternatively select OXV0_PROVIDER=xai|openai|anthropic and OXV0_MODEL to use stored
credentials or provider environment keys. xAI OAuth and API keys are connected;
OpenAI/Anthropic currently require API keys. Other auth catalog entries do not
imply a native request adapter. Authentication resolves on a worker for each
request, so login/logout changes take effect without restarting the engine.
OXV0_API_KEY overrides stored auth. Custom OXV0_BASE_URL requires explicit keys;
stored credentials cannot be redirected to an arbitrary endpoint.
Direct bash RPC accepts command and optional excludeFromContext:boolean. It uses
the native subprocess executor with bounded delta events and a 120-second limit;
abort_bash cancels only direct shell execution. Results append as bashExecution
messages in the session JSONL. Output is limited to256KiB with a truncation marker.
Without configuration, prompt reports that error explicitly and --once exits
unsuccessfully. Existing sessions are opened
by file path. Default sessions: ~/.ox/sessions/--cwd--/*.jsonl.
New sessions store canonical.journal.v1 records directly, including durable
stream deltas, completed messages, native continuation metadata and state.
The same record bytes are emitted on RPC; command responses and the
canonical_replay_end transport boundary are separate from journal records.
Legacy OX v1-v3 journals are read-only: import-session creates a new canonical
copy, preserves the source and prints the destination path for --session.
OX_CODING_AGENT_DIR and OX_CODING_AGENT_SESSION_DIR override session directories.
set_http_idle_timeout(timeoutMs:number|null) controls idle waits between body chunks for
ordinary and summary requests; null disables the idle deadline. Default60000ms,
accepted1..86400000ms; the separate connect deadline remains15s. set_transport
accepts sse, auto (currently effective SSE), or websocket for Responses adapters.
WebSocket uses one connection per response with a full request context, bounded
8 MiB messages and a 15-second connect/send deadline. It requires a valid terminal
response event; early disconnects fail and cancellation drops the connection.
Chat Completions and Messages adapters reject WebSocket. Settings require idle
admission; persist:true saves defaults for future sessions.

The RPC engine loads project instructions before ordinary model requests. It
selects AGENTS.override.md, AGENTS.md, AGENTS.MD, CLAUDE.md, CLAUDE.MD in that order
per directory: agent directory first, then root-to-session-cwd ancestry. The
default agent directory is ~/.ox; OX_HOME overrides the OX root and
OX_CODING_AGENT_DIR overrides the resource directory. Nested
linked worktree copies shadow the matching main-repository instruction file.
Files are UTF-8 with optional BOM, limited to512KiB each/2MiB total. Invalid files
fail before provider dispatch. Instructions are reread per request and are not
copied into the journal. Global SYSTEM.md and APPEND_SYSTEM.md come from the agent
directory. Project overrides in .ox require saved trust=true in the agent
directory's trust.json. The nearest explicit boolean decision wins.
set_project_trust(choice:trust|trust-parent|untrust) commits an idle session's cwd
decision under an OS lock with atomic replacement. /trust uses this engine command.
Absent or empty SYSTEM.md uses the native tool-aware default.
APPEND_SYSTEM and project instructions follow.
Documentation packaging and session-only/extension trust policies remain open; this is not full resource parity.

Prompt templates: /name resolves agentDir/prompts/name.md first, then trusted
project .ox/prompts/name.md. BOM/newlines are normalized and
YAML frontmatter removed after validation. $1, $ARGUMENTS, $@, defaults and slices
expand once before user/queue admission, bounded to2MiB. Unknown names are literal.
Invalid frontmatter errors before journal mutation. The TUI receives engine-owned
completion metadata catalogs asynchronously.
Skill metadata loads from the global agent skills directory, then trusted project
.ox/skills. SKILL.md stops recursive discovery; names use first-wins
precedence and canonical file duplicates are skipped. .gitignore/.ignore/.fdignore
apply. Model prompts receive escaped names/descriptions/paths, not bodies; boolean
disable-model-invocation hides metadata. Discovery is bounded to4096entries,
64levels,512skills and4MiB total reads, with512KiB per file. Catalog diagnostics
are returned by get_skills together with sessionGeneration and skillPaths.
set_skill_paths(paths:string[]) accepts up to64 nonempty strings of4096bytes each;
relative paths use session cwd, outer whitespace is trimmed and ~/ uses HOME.
Explicit directories/files follow default roots in supplied order. Without
persist, the setting changes the active engine; persist:true saves only
future-session defaults. Catalog reads use bounded workers.
get_templates returns effective first-name templates with description, optional
argumentHint, filePath, diagnostics, templatePaths and captured sessionGeneration.
Description falls back to the first nonempty body line, limited to60UTF-16 units.
Catalog discovery is nonrecursive and bounded to4096entries/512templates/4MiB.
/skill:name args explicitly loads a discovered skill, including one hidden from
model invocation. Engine admission wraps its body with location/reference context
and appends trimmed arguments once. Unknown names remain literal. Queued commands
freeze expanded content at acceptance; the TUI forwards the original command.
set_template_paths(paths:string[]) configures up to64 additional files/directories,
after global/trusted-project defaults and in supplied order. Relative paths use
session cwd; outer whitespace and ~/ are resolved. Each path is limited to4096bytes.
The list appears in get_state.templatePaths. persist:true saves future-session
defaults without changing the active list. Explicit paths are operator-selected, not auto-loaded
from untrusted project settings.
Local ID lookup prefers exact identity, then the latest matching prefix. For a
different project, supply its explicit JSONL path. Legacy sources can be imported
read-only into a new canonical.journal.v1 session; direct writable resume requires
the canonical journal format.
