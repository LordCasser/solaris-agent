# Session configuration cross-language fixture

Each runner uses only its public SDK/HTTP API with an injected controlled protocol. It prints one JSON object (no log text on stdout). Files: `typescript/test/configuration-contract-runner.ts`, `python/scripts/configuration-contract-runner.py`, `rust/examples/configuration_contract.rs`.

Create an interactive channel with role main: model `p/old`, instructions `OLD`, maxOutputTokens 1000, timeoutMs 120000. Provider p has models old/new with wire IDs old/new, contextTokens 32000 and maxOutputTokens 8000. Expose main instructions `{review:{label:"Review",value:"PRIVATE_REVIEW"}}`, model `["p/old","p/new"]`, maxOutputTokens range 1..4000, timeoutMs range 1000..120000, knowledge root containing `software-engineer/archtecture/SKILL.md` text `PRIVATE_SKILL`. Keep implementationHash constant and use valid principal/session/request IDs.

1. GET configuration. `options.knowledge` must itself be an array of IDs in every SDK/HTTP projection; report that exact array as `skillIds`, without adapting a different native shape. `privateHidden` is true only if serialized response contains neither PRIVATE_REVIEW, PRIVATE_SKILL nor the absolute skills directory.
2. Invalid configure with main maxOutputTokens 0 must return 400 `invalid-configuration` and preserve values `{}`. Report `invalidAtomic`.
3. Admit A and block its first protocol request using an event. Admit B while A is running. PUT/SDK configure `{conversations:{main:{instructions:"review",model:"p/new",maxOutputTokens:2000}},limits:{timeoutMs:60000},knowledge:["software-engineer/archtecture"]}` with current branchId. Admit C. Release A and let all three complete with text `ok`. Report each actual protocol payload `{model,output,review,skill}` in invocation order, where review/skill mean presence of the private strings in any payload message. A/B use old/1000/false/false; C uses new/2000/true/true.
4. Report `queuedModelsFrozen` from actual payload model order old, old, new. Native tests separately verify input deadlines retain the budget fixed at admission; this cross-language field makes no claim about deadlines.
5. Close and reopen same data directory using same channel/provider/implementation. Read configuration and usage without executing. Report `coldStable` true if selected values unchanged and attempts count remains 3; current authorization must allow configure/read/execute. Report `statuses` as completed/completed/completed.

Expected object:
```json
{"skillIds":["software-engineer/archtecture"],"privateHidden":true,"invalidAtomic":true,"payloads":[{"model":"old","output":1000,"review":false,"skill":false},{"model":"old","output":1000,"review":false,"skill":false},{"model":"new","output":2000,"review":true,"skill":true}],"queuedModelsFrozen":true,"coldStable":true,"statuses":["completed","completed","completed"]}
```

Use actual SDK native method names; HTTP field names and results remain identical. Each runner must clean its temp directory and close the runtime. Focused native tests separately cover denied configure, skills authorization, child caps, cancellation, compaction, loop and rewind.

## Shared input-tree budget cases

Also include a `budgets` field in the output with the following object. Use separate sessions/channels so defaults and history do not interfere:

```json
{"model":{"status":"failed","code":"model-call-limit","withinLimit":true,"coldStable":true},"tool":{"status":"failed","code":"tool-call-limit","externalCalls":0,"coldStable":true}}
```

- Model case: interactive parent can delegate to a child with end schema. Base maxModelCalls is 8, configuration exposes maxModelCalls range 1..8; select 2. Parent first response creates two children in one tool batch, with distinct keys. Child protocol responses are valid end calls; parent later responses may finish with text. The input must fail with model-call-limit as root+children compete for the total of 2 new logical model requests. `withinLimit` is true when total actual model protocol calls is <= 2 (which child wins is deliberately unspecified). Close, reopen, recover and verify no further protocol call, same terminal result and usage: `coldStable`.
- Tool case: base maxToolCalls is 8; expose range 1..8 and select 1. Parent first response creates exactly one child; child first response calls ordinary registered `query`, allowed to parent and child. Its handler increments an external-call counter. Parent later responses may finish with text. The create has consumed the only tool slot, so child's query must not execute and the whole input must fail tool-call-limit. `externalCalls` remains zero. Cold recovery preserves the result and counter.

The original queue fixture's required fields remain unchanged. Budget cases must assert actual outcomes, not synthesize success fields.

## Admission authorization race

Add `admissionRace: {deniedBeforeAcceptance:true,latestSelection:true,coldStable:true}` from an isolated session. Gate execute authorization for the old selected model after the admission selection is captured. While authorization waits, configure the new model/output=2000/skill and deny execute for the new selection. Release the old authorization: submission must fail with 403, `findInput` must return no input for that ID, and no protocol request may start. Then grant execute, submit the same ID, and verify the actual new wire model, output and skill. Close/open and verify the completed input, selected values and protocol call count remain stable. A stale authorization cannot admit the new selection, and internal config conflicts must be retried within the API.
